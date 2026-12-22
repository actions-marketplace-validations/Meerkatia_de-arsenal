"""Kafka source: offsets in Hasta's checkpoint, bounded batches, exact replay."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hasta.model import BatchLimits, CommittedBatch, StreamPosition
from hasta.runner import StreamRunner
from hasta.sink import PugioStreamingSink
from hasta.sources.kafka import KafkaRecord, KafkaSource, PartitionEnd
from hasta.spec import KafkaSourceSpec, StreamSpec
from pydantic import ValidationError

from arsenal_core.errors import FatalError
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
                out.append(KafkaRecord(partition, position, key, value, 1_700_000_000_000))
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
    with pytest.raises(FatalError, match="partition 0 offset 0 is not JSON"):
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
