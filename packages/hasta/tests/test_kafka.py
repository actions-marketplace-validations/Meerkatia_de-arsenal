"""Kafka source: offsets in Hasta's checkpoint, bounded batches, exact replay."""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import ANY

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hasta.cli import app
from hasta.model import BatchLimits, CommittedBatch, StreamPosition
from hasta.runner import StreamRunner, build_source
from hasta.sink import PugioStreamingSink
from hasta.sources.kafka import KafkaRecord, KafkaSource, PartitionEnd
from hasta.spec import KafkaSourceSpec, StreamSpec
from hasta.status import read_backlog, stream_status
from pydantic import ValidationError
from typer.testing import CliRunner

from arsenal_core.errors import FatalError, RetryableError
from arsenal_core.execution import OutputProof
from arsenal_core.state import StateStore

TOPIC = "orders"


class FakeKafka:
    """An in-memory topic with librdkafka-like reads.

    ``logs[p]`` maps offset -> (key, value); offsets missing below the end are
    transaction markers or compacted records. ``low[p]`` is the oldest offset.
    """

    def __init__(self, partitions: int = 2) -> None:
        self.logs: dict[int, dict[int, tuple[bytes | None, bytes | None]]] = {
            p: {} for p in range(partitions)
        }
        self.ends: dict[int, int] = dict.fromkeys(range(partitions), 0)
        self.low: dict[int, int] = dict.fromkeys(range(partitions), 0)
        self.positions: dict[int, int] = {}
        self.eof_sent: set[int] = set()
        self.closed = False
        self.stamps: dict[tuple[int, int], int | None] = {}

    def produce(self, partition: int, value: object, key: str | None = None) -> int:
        offset = self.ends[partition]
        raw = value if isinstance(value, bytes) else json.dumps(value).encode()
        self.logs[partition][offset] = (None if key is None else key.encode(), raw)
        self.ends[partition] = offset + 1
        return offset

    def marker(self, partition: int) -> None:
        self.ends[partition] += 1

    # KafkaClient -----------------------------------------------------------

    def partitions(self, topic: str) -> list[int]:
        assert topic == TOPIC
        return sorted(self.logs)

    def watermarks(self, topic: str, partition: int) -> tuple[int, int]:
        return self.low[partition], self.ends[partition]

    def assign(self, topic: str, offsets: Mapping[int, int]) -> None:
        self.positions = dict(offsets)
        self.eof_sent = set()

    def consume(self, count: int, timeout: float) -> list[KafkaRecord | PartitionEnd]:
        out: list[KafkaRecord | PartitionEnd] = []
        # Interleave partitions, like a real consumer fetching several at once.
        while len(out) < count:
            progressed = False
            for partition in sorted(self.positions):
                position = self.positions[partition]
                while position < self.ends[partition] and position not in self.logs[partition]:
                    position += 1
                self.positions[partition] = position
                if position >= self.ends[partition]:
                    if partition not in self.eof_sent:
                        self.eof_sent.add(partition)
                        out.append(PartitionEnd(partition, position))
                    continue
                key, value = self.logs[partition][position]
                stamp = self.stamps.get((partition, position), 1_700_000_000_000)
                out.append(KafkaRecord(partition, position, key, value, stamp))
                self.positions[partition] = position + 1
                progressed = True
                if len(out) >= count:
                    break
            if not progressed:
                break
        return out

    def unassign(self) -> None:
        self.positions = {}

    def close(self) -> None:
        self.closed = True


def source_spec(**overrides: object) -> KafkaSourceSpec:
    raw: dict[str, object] = {"type": "kafka", "bootstrap_servers": "broker:9092", "topic": TOPIC}
    raw.update(overrides)
    return KafkaSourceSpec.model_validate(raw)


def source(fake: FakeKafka, **overrides: object) -> KafkaSource:
    return KafkaSource(source_spec(**overrides), stream_name="orders", client=fake)


LIMITS = BatchLimits(max_records=1000, max_bytes=10_000_000, max_wait_seconds=5)


def offsets(position: StreamPosition) -> dict[str, int]:
    return dict(position.value["offsets"])


def test_first_poll_reads_every_partition_to_its_high_watermark() -> None:
    fake = FakeKafka()
    for i in range(3):
        fake.produce(0, {"id": i, "amount": i * 10})
    fake.produce(1, {"id": 100, "amount": 1}, key="k")
    batch = source(fake).poll(None, LIMITS)

    assert offsets(batch.start) == {"0": 0, "1": 0}
    assert offsets(batch.end) == {"0": 3, "1": 1}
    assert batch.events.num_rows == 4
    assert batch.events.column("id").to_pylist() == [0, 1, 2, 100]
    assert batch.events.column("_kafka_partition").to_pylist() == [0, 0, 0, 1]
    assert batch.events.column("_kafka_offset").to_pylist() == [0, 1, 2, 0]
    assert batch.events.column("_kafka_key").to_pylist() == [None, None, None, "k"]
    assert not batch.source_exhausted


def test_next_poll_starts_at_the_checkpoint_and_is_empty_when_caught_up() -> None:
    fake = FakeKafka()
    fake.produce(0, {"id": 1})
    src = source(fake)
    first = src.poll(None, LIMITS)
    empty = src.poll(first.end, LIMITS)
    assert empty.events.num_rows == 0
    assert empty.start == first.end
    assert offsets(empty.end) == offsets(first.end)

    fake.produce(0, {"id": 2})
    fake.produce(1, {"id": 3})
    later = src.poll(first.end, LIMITS)
    assert later.events.column("id").to_pylist() == [2, 3]
    assert offsets(later.end) == {"0": 2, "1": 1}


def test_latest_start_skips_history_and_pins_concrete_offsets() -> None:
    fake = FakeKafka()
    for i in range(5):
        fake.produce(0, {"id": i})
    src = source(fake, start="latest")
    first = src.poll(None, LIMITS)
    assert first.events.num_rows == 0
    assert offsets(first.start) == {"0": 5, "1": 0}

    fake.produce(0, {"id": 99})
    assert src.poll(first.end, LIMITS).events.column("id").to_pylist() == [99]


def test_max_records_keeps_a_contiguous_prefix_of_each_partition() -> None:
    fake = FakeKafka()
    for i in range(10):
        fake.produce(0, {"id": i})
        fake.produce(1, {"id": 100 + i})
    src = source(fake)
    limits = BatchLimits(max_records=7, max_bytes=10_000_000, max_wait_seconds=5)

    seen: list[int] = []
    position: StreamPosition | None = None
    for _ in range(10):
        batch = src.poll(position, limits)
        assert batch.events.num_rows <= 7
        for p in (0, 1):
            got = [
                o
                for o, part in zip(
                    batch.events.column("_kafka_offset").to_pylist()
                    if batch.events.num_rows
                    else [],
                    batch.events.column("_kafka_partition").to_pylist()
                    if batch.events.num_rows
                    else [],
                    strict=True,
                )
                if part == p
            ]
            begin = offsets(batch.start).get(str(p), 0)
            assert got == list(range(begin, begin + len(got)))
            assert offsets(batch.end)[str(p)] == begin + len(got)
        if batch.events.num_rows:
            seen.extend(batch.events.column("id").to_pylist())
        position = batch.end
    assert sorted(seen) == list(range(10)) + list(range(100, 110))


def test_offsets_without_records_up_to_the_watermark_are_consumed() -> None:
    fake = FakeKafka(partitions=1)
    fake.produce(0, {"id": 1})
    fake.marker(0)  # e.g. a transaction commit marker at offset 1
    batch = source(fake).poll(None, LIMITS)
    assert batch.events.num_rows == 1
    assert offsets(batch.end) == {"0": 2}


def test_offsets_deleted_by_retention_fail_loudly() -> None:
    fake = FakeKafka(partitions=1)
    for i in range(5):
        fake.produce(0, {"id": i})
    fake.low[0] = 3
    with pytest.raises(FatalError, match=r"offsets 1\.\.2 were deleted"):
        source(fake).poll(StreamPosition({"offsets": {"0": 1}}), LIMITS)


def test_a_partition_added_later_starts_at_its_oldest_offset() -> None:
    fake = FakeKafka(partitions=1)
    fake.produce(0, {"id": 1})
    src = source(fake, start="latest")
    first = src.poll(None, LIMITS)
    fake.logs[1] = {}
    fake.ends[1] = 0
    fake.low[1] = 0
    fake.produce(1, {"id": 2})
    later = src.poll(first.end, LIMITS)
    assert later.events.column("id").to_pylist() == [2]


def test_non_json_values_fail_unless_raw() -> None:
    fake = FakeKafka(partitions=1)
    fake.produce(0, b"not json")
    with pytest.raises(FatalError, match="partition 0 offset 0 is not JSON; use on_bad_message"):
        source(fake).poll(None, LIMITS)
    batch = source(fake, value_format="raw").poll(None, LIMITS)
    assert batch.events.column("value").to_pylist() == ["not json"]


def test_reserved_metadata_names_in_a_value_are_rejected() -> None:
    fake = FakeKafka(partitions=1)
    fake.produce(0, {"_kafka_offset": 1})
    with pytest.raises(FatalError, match="reserved"):
        source(fake).poll(None, LIMITS)


def test_replay_returns_the_same_batch_even_after_more_messages_arrive() -> None:
    fake = FakeKafka()
    for i in range(4):
        fake.produce(i % 2, {"id": i})
    src = source(fake)
    limits = BatchLimits(max_records=3, max_bytes=10_000_000, max_wait_seconds=5)
    planned = src.poll(None, limits)
    for i in range(4, 20):
        fake.produce(i % 2, {"id": i})

    again = src.replay(planned.start, planned.end)
    assert again.start == planned.start
    assert again.end == planned.end
    assert again.event_hash == planned.event_hash
    assert again.events.equals(planned.events)


def test_spec_rejects_secrets_and_reserved_properties() -> None:
    with pytest.raises(ValidationError, match="looks like a secret"):
        source_spec(properties={"ssl.key.password": "x"})
    with pytest.raises(ValidationError, match="set by Hasta"):
        source_spec(properties={"group.id": "mine"})
    with pytest.raises(ValidationError, match="sasl_username_env"):
        source_spec(sasl_password_env="KAFKA_PASSWORD")
    assert source_spec(properties={"security.protocol": "SASL_SSL"}).properties


def stream_spec(tmp_path: Path, **source_overrides: object) -> StreamSpec:
    return StreamSpec.model_validate(
        {
            "name": "orders",
            "state_dir": str(tmp_path / "state"),
            "source": {
                "type": "kafka",
                "bootstrap_servers": "broker:9092",
                "topic": TOPIC,
                **source_overrides,
            },
            "stream": {
                "name": "orders",
                "batch": {"max_records": 5, "max_bytes": 1_000_000, "max_wait_seconds": 5},
            },
            "sink": {"type": "parquet", "path": str(tmp_path / "out")},
        }
    )


def test_broker_address_is_not_part_of_batch_identity(tmp_path: Path) -> None:
    a = stream_spec(tmp_path).revision_payload()
    b = stream_spec(
        tmp_path, bootstrap_servers="other:9092", properties={"client.id": "x"}
    ).revision_payload()
    assert a == b


class CrashAfterWrite:
    """Writes the batch, then dies before Hasta commits its checkpoint."""

    def __init__(self, inner: PugioStreamingSink, crash_on: set[int]) -> None:
        self.inner = inner
        self.capabilities = inner.capabilities
        self.crash_on = crash_on
        self.writes: list[str] = []

    def write_batch(self, batch: CommittedBatch, table: pa.Table) -> OutputProof:
        proof = self.inner.write_batch(batch, table)
        self.writes.append(batch.batch_id)
        if len(self.writes) in self.crash_on:
            raise RuntimeError("simulated crash after the sink write")
        return proof


def read_out(tmp_path: Path) -> list[dict[str, Any]]:
    files = sorted((tmp_path / "out").rglob("*.parquet"))
    tables: list[pa.Table] = [pq.read_table(f) for f in files]  # pyright: ignore[reportUnknownMemberType]
    return [row for table in tables for row in table.to_pylist()]


def test_a_crash_between_write_and_commit_replays_the_same_batch(tmp_path: Path) -> None:
    fake = FakeKafka()
    for i in range(12):
        fake.produce(i % 2, {"id": i})
    spec = stream_spec(tmp_path)
    store = StateStore(tmp_path / "state" / "orders.db")
    sink = CrashAfterWrite(PugioStreamingSink(spec.sink), crash_on={2, 4})

    def runner() -> StreamRunner:
        return StreamRunner(spec, source=source(fake), sink=sink, store=store, sleep=lambda _: None)

    for _ in range(20):
        try:
            report = runner().run(max_batches=1)
        except RuntimeError:
            # More messages land while the "process" is down: a fresh poll
            # would read a bigger batch than the one already written.
            for i in range(3):
                fake.produce(i % 2, {"id": 1000 + len(sink.writes) * 10 + i})
            continue
        assert report.polls == 1

    rows = read_out(tmp_path)
    keys = [(r["_kafka_partition"], r["_kafka_offset"]) for r in rows]
    assert len(keys) == len(set(keys)), "a replayed batch was written twice"
    produced = {(p, o) for p, log in fake.logs.items() for o in log}
    assert set(keys) == produced
    # Each crashed batch was written again under the same identity.
    assert sink.writes[1] == sink.writes[2]
    assert sink.writes[3] == sink.writes[4]
    assert len(sink.writes) == len(set(sink.writes)) + 2


# -- on_bad_message: quarantine ----------------------------------------------

CONTRACT = {
    "on_violation": "quarantine",
    "allow_extra": True,
    "columns": [
        {"name": "id", "type": "int64", "nullable": False},
        {"name": "note", "type": "string", "nullable": True},
    ],
}

BAD_VALUES: list[object] = [
    b"not json",
    b"\xff\xfe",
    b"[1, 2]",
    b"",
    {"_kafka_offset": 1, "id": 1},
    {"id": "abc"},
    {"id": None},
    {"note": "no id"},
    {"id": 1, "note": 7},
]


def quarantine_spec(tmp_path: Path, **stream: object) -> StreamSpec:
    raw = stream_spec(tmp_path, on_bad_message="quarantine").model_dump(mode="json", by_alias=True)
    raw["contract"] = CONTRACT
    raw["stream"].update(stream)
    return StreamSpec.model_validate(raw)


def run_spec(spec: StreamSpec, fake: FakeKafka, batches: int = 1) -> Any:
    built = StreamRunner(spec, source=build_source(spec, client=fake), sleep=lambda _: None)
    try:
        return built.run(max_batches=batches)
    finally:
        built.close()


def dlq_messages(tmp_path: Path) -> list[dict[str, Any]]:
    files = sorted((tmp_path / "state" / "dlq" / "orders").glob("*-messages.parquet"))
    tables: list[pa.Table] = [pq.read_table(f) for f in files]  # pyright: ignore[reportUnknownMemberType]
    rows: list[dict[str, Any]] = [row for table in tables for row in table.to_pylist()]
    return sorted(rows, key=lambda r: (r["_kafka_partition"], r["_kafka_offset"]))


def test_bad_messages_are_set_aside_and_the_stream_goes_on(tmp_path: Path) -> None:
    fake = FakeKafka(partitions=1)
    fake.produce(0, {"id": 1, "note": "a"})
    for value in BAD_VALUES:
        fake.produce(0, value)
    fake.produce(0, {"id": 2})
    spec = quarantine_spec(tmp_path)

    report = run_spec(spec, fake, batches=3)

    assert report.quarantined == len(BAD_VALUES)
    assert sorted(r["id"] for r in read_out(tmp_path)) == [1, 2]
    kept = dlq_messages(tmp_path)
    assert [r["_kafka_offset"] for r in kept] == list(range(1, 1 + len(BAD_VALUES)))
    reasons = [r["reason"] for r in kept]
    assert reasons[:4] == ["is not JSON", "is not JSON", "is not a JSON object"] + [
        "is not a JSON object"
    ]
    assert "reserved" in reasons[4]
    assert reasons[5:] == [
        "field 'id' is not int64",
        "field 'id' is missing or null",
        "field 'id' is missing or null",
        "field 'note' is not string",
    ]
    assert kept[0]["value"] == "not json"
    assert kept[1]["value"] is None and kept[1]["value_base64"] == "//4="


def test_a_batch_of_only_bad_messages_moves_the_checkpoint(tmp_path: Path) -> None:
    fake = FakeKafka(partitions=1)
    fake.produce(0, b"nope")
    spec = quarantine_spec(tmp_path)
    assert run_spec(spec, fake).quarantined == 1
    fake.produce(0, {"id": 5})
    assert run_spec(spec, fake).quarantined == 0
    assert [r["id"] for r in read_out(tmp_path)] == [5]


def test_a_bad_event_time_is_set_aside(tmp_path: Path) -> None:
    fake = FakeKafka(partitions=1)
    fake.produce(0, {"id": 1, "at": "2026-12-25T00:00:00+00:00"})
    fake.produce(0, {"id": 2, "at": "yesterday"})
    fake.produce(0, {"id": 3})
    spec = quarantine_spec(tmp_path, event_time={"field": "at"})
    assert run_spec(spec, fake).quarantined == 2
    assert [r["id"] for r in read_out(tmp_path)] == [1]


def test_a_replay_sets_the_same_messages_aside_once(tmp_path: Path) -> None:
    fake = FakeKafka(partitions=1)
    fake.produce(0, {"id": 1})
    fake.produce(0, b"nope")
    spec = quarantine_spec(tmp_path)
    store = StateStore(tmp_path / "state" / "orders.db")
    sink = CrashAfterWrite(PugioStreamingSink(spec.sink), crash_on={1})
    src = build_source(spec, client=fake)
    with pytest.raises(RuntimeError, match="simulated"):
        StreamRunner(spec, source=src, sink=sink, store=store).run_once()
    fake.produce(0, b"later")
    StreamRunner(spec, source=src, sink=sink, store=store).run_once()

    assert sink.writes[0] == sink.writes[1]
    assert [r["_kafka_offset"] for r in dlq_messages(tmp_path)] == [1]
    assert [r["id"] for r in read_out(tmp_path)] == [1]


def test_fail_stays_the_default_and_keeps_the_revision(tmp_path: Path) -> None:
    default = stream_spec(tmp_path)
    assert default.source.type == "kafka" and default.source.on_bad_message == "fail"
    assert "on_bad_message" not in default.revision_payload()["source"]
    changed = stream_spec(tmp_path, on_bad_message="quarantine").revision_payload()
    assert changed["source"]["on_bad_message"] == "quarantine"
    with pytest.raises(ValidationError, match="needs value_format: json"):
        source_spec(value_format="raw", on_bad_message="quarantine")


def test_a_field_missing_from_the_first_message_is_kept() -> None:
    fake = FakeKafka(partitions=1)
    fake.produce(0, {"id": 1})
    fake.produce(0, {"id": 2, "coupon": "X"})
    events = source(fake).poll(None, LIMITS).events
    assert events.column("coupon").to_pylist() == [None, "X"]
    assert events.column_names[-4:] == [
        "_kafka_partition",
        "_kafka_offset",
        "_kafka_timestamp",
        "_kafka_key",
    ]


def test_mixed_types_in_an_undeclared_field_name_the_field() -> None:
    fake = FakeKafka(partitions=1)
    fake.produce(0, {"id": 1})
    fake.produce(0, {"id": "x"})
    with pytest.raises(FatalError, match="kafka field 'id' has values of different types"):
        source(fake).poll(None, LIMITS)


# -- backlog -----------------------------------------------------------------


def at(partition_offsets: dict[str, int]) -> StreamPosition:
    return StreamPosition({"offsets": partition_offsets})


def test_backlog_counts_what_waits_and_finds_the_oldest() -> None:
    fake = FakeKafka()
    for i in range(6):
        fake.produce(i % 2, {"id": i})
    fake.stamps = {(0, 1): 5_000, (1, 2): 4_000, (0, 0): 1}
    src = source(fake)

    backlog = src.backlog(at({"0": 1, "1": 2}))

    assert (backlog.behind, backlog.lost) == (3, 0)
    assert {p: b.behind for p, b in backlog.partitions.items()} == {0: 2, 1: 1}
    assert backlog.oldest_timestamp_ms == 4_000  # not (0, 0), which was already read
    assert fake.positions == {}

    done = src.backlog(at({"0": 3, "1": 3}))
    assert (done.behind, done.oldest_timestamp_ms) == (0, None)


def test_backlog_without_a_checkpoint_follows_start() -> None:
    fake = FakeKafka(partitions=1)
    for i in range(4):
        fake.produce(0, {"id": i})
    assert source(fake).backlog(None).behind == 4
    assert source(fake, start="latest").backlog(None).behind == 0


def test_backlog_reports_offsets_lost_to_retention() -> None:
    fake = FakeKafka(partitions=1)
    for i in range(5):
        fake.produce(0, {"id": i})
    fake.low[0] = 3
    backlog = source(fake).backlog(at({"0": 1}))
    assert (backlog.behind, backlog.lost) == (2, 2)


def test_backlog_with_only_markers_or_no_timestamps_has_no_oldest() -> None:
    fake = FakeKafka(partitions=1)
    fake.marker(0)
    assert source(fake).backlog(at({"0": 0})).oldest_timestamp_ms is None
    fake.produce(0, {"id": 1})
    fake.stamps = {(0, 1): None}
    assert source(fake).backlog(at({"0": 0})).oldest_timestamp_ms is None


def status_of(spec: StreamSpec, tmp_path: Path, fake: FakeKafka) -> dict[str, Any]:
    store = StateStore(tmp_path / "state" / "orders.db")
    try:
        # An hour after the last commit, so only the backlog can make the stream healthy.
        later = datetime.now(UTC) + timedelta(hours=1)
        backlog = read_backlog(spec, store, client=fake, now=later)
        return stream_status(spec, store, now=later, backlog=backlog)
    finally:
        store.close()


def test_status_judges_a_quiet_topic_healthy_and_a_waiting_one_lagging(tmp_path: Path) -> None:
    fake = FakeKafka(partitions=1)
    fake.produce(0, {"id": 1})
    spec = quarantine_spec(tmp_path)
    run_spec(spec, fake)

    quiet = status_of(spec, tmp_path, fake)
    assert quiet["health"]["status"] == "healthy"
    assert quiet["backlog"]["records_behind"] == 0

    fake.produce(0, {"id": 2})
    waiting = status_of(spec, tmp_path, fake)
    assert waiting["health"]["status"] == "lagging" and waiting["health"]["alert"]
    assert "1 record(s) behind; the oldest has waited" in waiting["health"]["reasons"][0]
    assert waiting["backlog"]["partitions"]["0"] == {
        "position": 1,
        "end": 2,
        "behind": 1,
        "lost": 0,
    }


def test_status_alerts_on_set_aside_messages_until_the_file_is_removed(tmp_path: Path) -> None:
    fake = FakeKafka(partitions=1)
    fake.produce(0, b"nope")
    spec = quarantine_spec(tmp_path)
    run_spec(spec, fake)

    health = status_of(spec, tmp_path, fake)
    assert health["health"]["status"] == "failing"
    assert health["health"]["reasons"][0].startswith("1 bad message(s) set aside")
    assert (health["batches"]["dlq"], health["batches"]["dlq_messages"]) == (1, 1)

    for path in (tmp_path / "state" / "dlq" / "orders").iterdir():
        path.unlink()
    assert status_of(spec, tmp_path, fake)["health"]["status"] == "healthy"


class DeadBroker(FakeKafka):
    def partitions(self, topic: str) -> list[int]:
        raise RetryableError("kafka metadata request failed: KafkaException")


def test_an_unreachable_broker_is_reported_and_the_last_commit_judged(tmp_path: Path) -> None:
    fake = FakeKafka(partitions=1)
    fake.produce(0, {"id": 1})
    spec = quarantine_spec(tmp_path)
    run_spec(spec, fake)
    status = status_of(spec, tmp_path, DeadBroker())
    assert "metadata request failed" in status["backlog"]["error"]
    assert status["health"]["status"] == "lagging"


# -- dlq_retention_days -------------------------------------------------------


def age_dlq(tmp_path: Path, days: int) -> None:
    for path in (tmp_path / "state" / "dlq" / "orders").glob("*.json"):
        reason = json.loads(path.read_text(encoding="utf-8"))
        reason["quarantined_at"] = (datetime.now(UTC) - timedelta(days=days)).isoformat()
        path.write_text(json.dumps(reason), encoding="utf-8")


def test_a_running_stream_deletes_old_messages_but_keeps_the_alert(tmp_path: Path) -> None:
    fake = FakeKafka(partitions=1)
    fake.produce(0, b"nope")
    kept = quarantine_spec(tmp_path)
    run_spec(kept, fake)
    age_dlq(tmp_path, days=8)
    run_spec(kept, fake)
    assert len(dlq_messages(tmp_path)) == 1  # no retention set: kept until a person deletes it

    limited = kept.model_copy(update={"dlq_retention_days": 7})
    run_spec(limited, fake)
    assert dlq_messages(tmp_path) == []
    assert status_of(limited, tmp_path, fake)["health"]["reasons"][0].startswith("1 bad message(s)")


def test_a_failed_cleanup_does_not_stop_the_stream(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = FakeKafka(partitions=1)
    fake.produce(0, {"id": 1})
    spec = quarantine_spec(tmp_path).model_copy(update={"dlq_retention_days": 7})

    def broken(*_: object, **__: object) -> int:
        raise PermissionError("read-only")

    monkeypatch.setattr("hasta.runner.expire_dlq", broken)
    assert run_spec(spec, fake).committed == 1


def test_retention_is_not_part_of_batch_identity(tmp_path: Path) -> None:
    spec = quarantine_spec(tmp_path)
    limited = spec.model_copy(update={"dlq_retention_days": 7})
    assert limited.revision_payload() == spec.revision_payload()
    assert "dlq_retention_days" not in spec.revision_payload()


# -- hasta status --fail-on-alert ---------------------------------------------


@pytest.mark.parametrize(
    ("backlog", "code", "message"),
    [
        ({"records_behind": 0, "oldest_waiting_seconds": None}, 0, ""),
        ({"records_behind": 9, "oldest_waiting_seconds": 900.0}, 1, "alert: 9 record(s) behind"),
        ({"error": "broker down"}, 2, "error: the backlog is unknown: broker down"),
    ],
)
def test_fail_on_alert_sets_the_exit_code(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    backlog: dict[str, Any],
    code: int,
    message: str,
) -> None:
    fake = FakeKafka(partitions=1)
    fake.produce(0, {"id": 1})
    spec = quarantine_spec(tmp_path)
    run_spec(spec, fake)
    path = tmp_path / "orders.yaml"
    dumped = spec.model_dump(mode="json", by_alias=True, exclude_none=True)
    path.write_text(json.dumps(dumped), encoding="utf-8")

    def known(*_: object) -> dict[str, Any]:
        return backlog

    monkeypatch.setattr("hasta.cli.read_backlog", known)

    plain = CliRunner().invoke(app, ["status", str(path)])
    assert plain.exit_code == 0, plain.output
    checked = CliRunner().invoke(app, ["status", str(path), "--fail-on-alert"])
    assert checked.exit_code == code, checked.output
    assert json.loads(checked.stdout) == {**json.loads(plain.stdout), "health": ANY}
    assert message in checked.stderr
