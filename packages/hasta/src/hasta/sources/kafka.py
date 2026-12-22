"""Kafka / Redpanda topic source with offsets owned by Hasta's checkpoint.

Position format: ``{"offsets": {"<partition>": <next offset>, ...}}``.

* A batch reads at most up to each partition's high watermark as seen when the
  poll starts, so it is bounded even when producers never stop.
* No consumer group offsets are committed. The checkpoint advances only after
  the sink has written the batch, under Hasta's lease.
* A batch that was planned but not committed (the process died between the
  sink write and the checkpoint) is re-read with :meth:`KafkaSource.replay`
  over exactly the recorded offset range, so it keeps its identity and the
  sink's idempotent write makes the retry a no-op.
* If retention or compaction has already deleted offsets the checkpoint still
  needs, the poll fails instead of silently skipping them.
"""

from __future__ import annotations

import json
import os
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol, cast

import pyarrow as pa

from arsenal_core.errors import FatalError, RetryableError
from arsenal_core.execution import canonical_hash
from hasta.model import BatchLimits, MicroBatch, StreamPosition
from hasta.spec import KafkaSourceSpec

METADATA_COLUMNS = ("_kafka_partition", "_kafka_offset", "_kafka_timestamp", "_kafka_key")
_CONSUME_CHUNK = 500
_CONSUME_TIMEOUT = 0.5


@dataclass(frozen=True)
class KafkaRecord:
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None
    timestamp_ms: int | None


@dataclass(frozen=True)
class PartitionEnd:
    """librdkafka reached the end of a partition at ``offset``."""

    partition: int
    offset: int


class KafkaClient(Protocol):
    """The handful of consumer calls the source needs; faked in tests."""

    def partitions(self, topic: str) -> list[int]: ...

    def watermarks(self, topic: str, partition: int) -> tuple[int, int]: ...

    def assign(self, topic: str, offsets: Mapping[int, int]) -> None: ...

    def consume(self, count: int, timeout: float) -> list[KafkaRecord | PartitionEnd]: ...

    def unassign(self) -> None: ...

    def close(self) -> None: ...


class ConfluentKafkaClient:
    """:class:`KafkaClient` over confluent-kafka (librdkafka)."""

    def __init__(self, spec: KafkaSourceSpec, stream_name: str) -> None:
        try:
            from confluent_kafka import Consumer
        except ImportError as exc:  # pragma: no cover - depends on the optional extra
            raise FatalError(
                "the kafka source needs confluent-kafka: pip install 'de-hasta[kafka]'"
            ) from exc
        config: dict[str, str | int | float | bool] = {
            # A pending fetch holds the broker connection for up to this long,
            # which also delays the watermark queries every poll starts with.
            "fetch.wait.max.ms": 50,
            **spec.properties,
            "bootstrap.servers": spec.bootstrap_servers,
            # librdkafka requires a group id even for assign(); nothing is committed to it.
            "group.id": f"hasta-{stream_name}",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "enable.partition.eof": True,
            "auto.offset.reset": "error",
            "isolation.level": "read_committed",
        }
        if spec.sasl_username_env and spec.sasl_password_env:
            username = os.environ.get(spec.sasl_username_env)
            password = os.environ.get(spec.sasl_password_env)
            if not username or not password:
                raise FatalError(
                    f"kafka SASL credentials missing: set {spec.sasl_username_env} "
                    f"and {spec.sasl_password_env}"
                )
            config["sasl.username"] = username
            config["sasl.password"] = password
        self._consumer = Consumer(config)

    def partitions(self, topic: str) -> list[int]:
        try:
            metadata = self._consumer.list_topics(topic, timeout=10)
        except Exception as exc:  # KafkaException: broker unreachable
            raise RetryableError(f"kafka metadata request failed: {type(exc).__name__}") from exc
        found = metadata.topics.get(topic)
        if found is None or found.error is not None or not found.partitions:
            raise FatalError(f"kafka topic {topic!r} does not exist or has no partitions")
        return sorted(int(p) for p in found.partitions)

    def watermarks(self, topic: str, partition: int) -> tuple[int, int]:
        from confluent_kafka import TopicPartition

        try:
            low, high = self._consumer.get_watermark_offsets(
                TopicPartition(topic, partition), timeout=10, cached=False
            )
        except Exception as exc:
            raise RetryableError(f"kafka watermark request failed: {type(exc).__name__}") from exc
        return int(low), int(high)

    def assign(self, topic: str, offsets: Mapping[int, int]) -> None:
        from confluent_kafka import TopicPartition

        self._consumer.assign([TopicPartition(topic, p, o) for p, o in sorted(offsets.items())])

    def consume(self, count: int, timeout: float) -> list[KafkaRecord | PartitionEnd]:
        from confluent_kafka import KafkaError

        out: list[KafkaRecord | PartitionEnd] = []
        for message in self._consumer.consume(count, timeout):
            error = message.error()
            partition = message.partition()
            offset = message.offset()
            if error is not None:
                if error.code() == KafkaError._PARTITION_EOF and partition is not None:
                    out.append(PartitionEnd(partition, int(offset or 0)))
                    continue
                if error.retriable():
                    raise RetryableError(f"kafka consume failed: {error.name()}")
                raise FatalError(f"kafka consume failed: {error.name()}")
            if partition is None or offset is None:
                continue
            kind, stamp = message.timestamp()
            value = message.value()
            key = message.key()
            out.append(
                KafkaRecord(
                    partition=partition,
                    offset=offset,
                    key=key if isinstance(key, bytes) or key is None else str(key).encode(),
                    value=value
                    if isinstance(value, bytes) or value is None
                    else str(value).encode(),
                    timestamp_ms=stamp if kind != 0 else None,
                )
            )
        return out

    def unassign(self) -> None:
        self._consumer.unassign()

    def close(self) -> None:
        self._consumer.close()


def _offsets(position: StreamPosition | None) -> dict[int, int]:
    if position is None:
        return {}
    raw: object = position.value.get("offsets", {})
    if not isinstance(raw, Mapping):
        raise ValueError("kafka checkpoint offsets must be a mapping")
    offsets: dict[int, int] = {}
    for key, value in cast(Mapping[object, object], raw).items():
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError("kafka checkpoint offsets must be integers")
        offsets[int(str(key))] = value
    return offsets


def _position(offsets: Mapping[int, int]) -> StreamPosition:
    return StreamPosition({"offsets": {str(p): o for p, o in sorted(offsets.items())}})


class KafkaSource:
    """Read one topic in bounded, replayable microbatches."""

    def __init__(
        self,
        spec: KafkaSourceSpec,
        *,
        stream_name: str,
        client: KafkaClient | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._spec = spec
        self._client: KafkaClient = client or ConfluentKafkaClient(spec, stream_name)
        self._clock = clock
        self.source_id = f"kafka:{spec.topic}"

    # -- positions -----------------------------------------------------------

    def _starting_offsets(
        self, after: StreamPosition | None
    ) -> tuple[dict[int, int], dict[int, int]]:
        """Concrete start offsets for every partition, and the high watermarks."""

        committed = _offsets(after)
        start: dict[int, int] = {}
        highs: dict[int, int] = {}
        for partition in self._client.partitions(self._spec.topic):
            low, high = self._client.watermarks(self._spec.topic, partition)
            highs[partition] = high
            if partition in committed:
                offset = committed[partition]
                if offset < low:
                    raise FatalError(
                        f"kafka topic {self._spec.topic!r} partition {partition}: offsets "
                        f"{offset}..{low - 1} were deleted by retention or compaction before "
                        "they were read; reset the checkpoint to continue from the oldest "
                        "message"
                    )
            elif after is None and self._spec.start == "latest":
                offset = high
            else:
                # Earliest, or a partition added to the topic after the stream began.
                offset = low
            start[partition] = offset
        return start, highs

    # -- reading -------------------------------------------------------------

    def poll(self, after: StreamPosition | None, limits: BatchLimits) -> MicroBatch:
        start, highs = self._starting_offsets(after)
        targets = {p: highs[p] for p in start if start[p] < highs[p]}
        records, done = self._read(start, targets, limits)
        end = dict(start)
        for record in records:
            end[record.partition] = record.offset + 1
        for partition in done:
            # Read to the target: offsets with no record (transaction markers,
            # compacted keys) up to the high watermark are consumed too.
            end[partition] = targets[partition]
        # With a checkpoint the batch starts exactly there; the first batch
        # starts at concrete offsets so that a replay can find them again.
        first = _position(start) if after is None else after
        return self._batch(first, end, records)

    def replay(self, start: StreamPosition, end: StreamPosition) -> MicroBatch:
        """Re-read a planned, uncommitted batch over exactly its recorded offsets."""

        begin = _offsets(start)
        stop = _offsets(end)
        current, _ = self._starting_offsets(start if begin else None)
        for partition in stop:
            # A partition added to the topic inside this batch began at its oldest offset.
            begin.setdefault(partition, current.get(partition, 0))
        targets = {p: o for p, o in stop.items() if begin[p] < o}
        records, _ = self._read(begin, targets, None)
        return self._batch(start, stop, records)

    def _read(
        self,
        start: Mapping[int, int],
        targets: Mapping[int, int],
        limits: BatchLimits | None,
    ) -> tuple[list[KafkaRecord], set[int]]:
        """Consume each partition in ``targets`` from ``start`` up to its target.

        Returns the records below each target and the partitions read all the
        way to it. With ``limits`` (a live poll) reading stops at max_records,
        max_bytes or max_wait_seconds, and what was kept is a contiguous prefix
        of every partition. Without limits (a replay) the whole range must be
        read.
        """

        if not targets:
            return [], set()
        self._client.assign(self._spec.topic, {p: start[p] for p in targets})
        try:
            return self._consume(targets, limits)
        finally:
            # Stop background fetching between polls; it would hold the
            # connection that the next poll's offset queries need.
            self._client.unassign()

    def _consume(
        self, targets: Mapping[int, int], limits: BatchLimits | None
    ) -> tuple[list[KafkaRecord], set[int]]:
        pending = set(targets)
        kept: list[KafkaRecord] = []
        size = 0
        deadline = None if limits is None else self._clock() + limits.max_wait_seconds
        full = False
        while pending and not full:
            if deadline is not None and self._clock() >= deadline:
                break
            for item in self._client.consume(_CONSUME_CHUNK, _CONSUME_TIMEOUT):
                if item.partition not in pending:
                    continue
                target = targets[item.partition]
                if isinstance(item, PartitionEnd) or item.offset >= target:
                    if item.offset >= target:
                        pending.discard(item.partition)
                    continue
                if limits is not None:
                    weight = len(item.value or b"") + len(item.key or b"")
                    over = len(kept) >= limits.max_records or size + weight > limits.max_bytes
                    if kept and over:
                        full = True
                        break
                    size += weight
                kept.append(item)
                if item.offset + 1 >= target:
                    pending.discard(item.partition)
        if limits is None and pending:
            raise RetryableError(
                f"kafka replay did not reach the recorded offsets for partitions {sorted(pending)}"
            )
        kept.sort(key=lambda r: (r.partition, r.offset))
        return kept, set(targets) - pending

    # -- output --------------------------------------------------------------

    def _batch(
        self,
        start: StreamPosition,
        end: Mapping[int, int],
        records: list[KafkaRecord],
    ) -> MicroBatch:
        table = self._table(records)
        event_hash = canonical_hash([[r.partition, r.offset] for r in records])
        return MicroBatch(start, _position(end), table, event_hash, False)

    def _table(self, records: Iterable[KafkaRecord]) -> pa.Table:
        rows: list[dict[str, Any]] = []
        for record in records:
            meta: dict[str, Any] = {
                "_kafka_partition": record.partition,
                "_kafka_offset": record.offset,
                "_kafka_timestamp": record.timestamp_ms,
                "_kafka_key": None if record.key is None else record.key.decode("utf-8", "replace"),
            }
            if self._spec.value_format == "raw":
                text = None if record.value is None else record.value.decode("utf-8", "replace")
                rows.append({"value": text, **meta})
                continue
            rows.append({**self._decode(record), **meta})
        if not rows:
            return pa.table({})
        return pa.Table.from_pylist(rows)

    def _decode(self, record: KafkaRecord) -> dict[str, Any]:
        where = f"partition {record.partition} offset {record.offset}"
        try:
            value: object = json.loads(record.value or b"null")
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise FatalError(
                f"kafka message at {where} is not JSON; use value_format: raw to land it as text"
            ) from exc
        if not isinstance(value, dict):
            raise FatalError(
                f"kafka message at {where} is not a JSON object; use value_format: raw"
            )
        fields = cast(dict[str, Any], value)
        clash = [name for name in METADATA_COLUMNS if name in fields]
        if clash:
            raise FatalError(f"kafka message at {where} has reserved field(s) {clash}")
        return fields

    def close(self) -> None:
        self._client.close()


__all__ = [
    "METADATA_COLUMNS",
    "ConfluentKafkaClient",
    "KafkaClient",
    "KafkaRecord",
    "KafkaSource",
    "PartitionEnd",
]
