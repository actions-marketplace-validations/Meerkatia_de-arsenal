"""One JSON-ready view of a stream for operators and the umbrella CLI."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from scorpio import StreamObservation, assess_stream

from arsenal_core.errors import ArsenalError
from arsenal_core.state import StateStore
from hasta.model import MESSAGES_SUFFIX, StreamPosition
from hasta.sources.kafka import KafkaClient, KafkaSource
from hasta.spec import StreamSpec
from pugio.dlq import dlq_dir, split_rejected_rows

_MIN_DEFAULT_LAG_SECONDS = 60.0
_POLL_INTERVALS_BEFORE_LAGGING = 5


def state_path(spec: StreamSpec) -> Path:
    return Path(spec.state_dir) / f"{spec.name}.db"


def stream_resource(spec: StreamSpec) -> str:
    return f"stream:{spec.name}:{spec.stream.name}"


def default_max_lag_seconds(spec: StreamSpec) -> float:
    """Five missed polls, but never less than a minute."""

    return max(
        _MIN_DEFAULT_LAG_SECONDS,
        _POLL_INTERVALS_BEFORE_LAGGING * spec.stream.poll_interval_seconds,
    )


def _message_files(spec: StreamSpec) -> int:
    """DLQ files that hold single bad messages of a batch that was loaded."""

    directory = dlq_dir(spec.state_dir, spec.name)
    return sum(1 for _ in directory.glob(f"*{MESSAGES_SUFFIX}.json")) if directory.is_dir() else 0


def dlq_batches(spec: StreamSpec) -> int:
    directory = dlq_dir(spec.state_dir, spec.name)
    return sum(1 for _ in directory.glob("*.json")) if directory.is_dir() else 0


def read_backlog(
    spec: StreamSpec,
    store: StateStore,
    *,
    client: KafkaClient | None = None,
    now: datetime | None = None,
) -> dict[str, Any] | None:
    """Ask the source what it holds beyond the checkpoint. None for sources that cannot say.

    Only Hasta can compute this: its offsets are in its own checkpoint, not in a consumer
    group. A broker that does not answer is reported as ``error``, not raised, so that the
    rest of the status is still shown.
    """

    if spec.source.type != "kafka":
        return None
    checkpoint = store.checkpoint(spec.name, spec.stream.name)
    after = StreamPosition(checkpoint.position) if checkpoint and checkpoint.position else None
    try:
        source = KafkaSource(spec.source, stream_name=spec.stream.name, client=client)
        try:
            backlog = source.backlog(after)
        finally:
            source.close()
    except ArsenalError as error:
        return {"error": str(error)}
    waited = None
    if backlog.oldest_timestamp_ms is not None:
        reference = now or datetime.now(UTC)
        waited = round(max(0.0, reference.timestamp() - backlog.oldest_timestamp_ms / 1000), 1)
    return {
        "records_behind": backlog.behind,
        "oldest_waiting_seconds": waited,
        "records_lost": backlog.lost,
        "partitions": {
            str(number): {
                "position": part.position,
                "end": part.end,
                "behind": part.behind,
                "lost": part.lost,
            }
            for number, part in sorted(backlog.partitions.items())
        },
    }


def stream_status(
    spec: StreamSpec,
    store: StateStore,
    *,
    max_lag_seconds: float | None = None,
    now: datetime | None = None,
    backlog: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """The stream's durable state, judged with ``backlog`` when :func:`read_backlog` gave one."""

    reference = now or datetime.now(UTC)
    checkpoint = store.checkpoint(spec.name, spec.stream.name)
    lease = store.lease(stream_resource(spec))
    summary = store.stream_batch_summary(spec.name, spec.stream.name)
    dlq_files = dlq_batches(spec)
    set_aside = split_rejected_rows(spec.state_dir, spec.name)
    seen = backlog or {}
    health = assess_stream(
        StreamObservation(
            last_commit_at=checkpoint.updated_at if checkpoint is not None else None,
            lease_expires_at=lease.expires_at.isoformat() if lease is not None else None,
            failed_batches=summary.by_status.get("failed", 0),
            pending_batches=summary.by_status.get("planned", 0),
            dlq_batches=dlq_files - _message_files(spec),
            late_rows=summary.late_rows,
            dlq_messages=set_aside,
            records_behind=seen.get("records_behind"),
            oldest_waiting_seconds=seen.get("oldest_waiting_seconds"),
            records_lost=seen.get("records_lost", 0),
        ),
        max_lag_seconds=max_lag_seconds or default_max_lag_seconds(spec),
        now=reference,
    )
    payload = {
        "stream": {"pipeline": spec.name, "name": spec.stream.name},
        "health": {
            "status": health.status,
            "alert": health.alert,
            "lag_seconds": None if health.lag_seconds is None else round(health.lag_seconds, 1),
            "max_lag_seconds": health.max_lag_seconds,
            "reasons": list(health.reasons),
        },
        "checkpoint": None
        if checkpoint is None
        else {
            "generation": checkpoint.generation,
            "position": dict(checkpoint.position),
            "watermark": checkpoint.watermark,
            "last_batch_id": checkpoint.last_batch_id,
            "updated_at": checkpoint.updated_at,
        },
        "lease": None
        if lease is None
        else {
            "owner_id": lease.owner_id,
            "fence": lease.fence,
            "expires_at": lease.expires_at.isoformat(),
            "expired": lease.is_expired(reference),
            "seconds_remaining": max(0.0, round((lease.expires_at - reference).total_seconds(), 1)),
        },
        "batches": {
            "by_status": dict(summary.by_status),
            "rows": summary.rows,
            "bytes": summary.bytes,
            "late_rows": summary.late_rows,
            "dlq": dlq_files,
            "dlq_messages": set_aside,
        },
        "sink": {"type": spec.sink.type, "target": sink_target(spec)},
    }
    if backlog is not None:
        payload["backlog"] = backlog
    return payload


def sink_target(spec: StreamSpec) -> str:
    sink = spec.sink.model_dump()
    if spec.sink.type == "duckdb":
        return f"{sink['path']}#{sink['table']}"
    if spec.sink.type == "postgres":
        return f"${sink['dsn_env']}#{sink['table']}"  # env var name, never the DSN
    if spec.sink.type == "iceberg":
        return f"iceberg:{sink['table']}"  # catalog properties may hold secrets
    return str(sink["path"])
