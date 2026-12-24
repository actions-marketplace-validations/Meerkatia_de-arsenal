"""Hasta writing straight to an Iceberg table (SQLite catalog, local warehouse).

Each batch is one Iceberg snapshot tagged with the batch id. A runner that dies
after the snapshot was committed but before the checkpoint replays the batch
under the same identity, and the sink skips it, so the table holds each row once.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from hasta.model import BatchLimits, CommittedBatch, MicroBatch, StreamPosition
from hasta.runner import StreamRunner
from hasta.sink import PugioStreamingSink
from hasta.spec import StreamSpec
from hasta.status import sink_target
from pydantic import ValidationError

from arsenal_core.execution import OutputProof
from arsenal_core.state import StateStore

pytest.importorskip("pyiceberg")
pytest.importorskip("sqlalchemy")


def catalog(root: Path) -> dict[str, str]:
    (root / "warehouse").mkdir(parents=True, exist_ok=True)
    return {
        "type": "sql",
        "uri": f"sqlite:///{(root / 'catalog.db').as_posix()}",
        "warehouse": (root / "warehouse").as_posix(),
    }


def iceberg_spec(tmp_path: Path, **sink: object) -> StreamSpec:
    return StreamSpec.model_validate(
        {
            "name": "bikes",
            "state_dir": str(tmp_path / "state"),
            "source": {
                "type": "rest_poll",
                "url": "https://api.example.test/bikes",
                "cursor": {
                    "request_param": "after",
                    "response_path": "next",
                    "event_id_path": "id",
                },
            },
            "stream": {
                "name": "bikes",
                "poll_interval_seconds": 0.01,
                "batch": {"max_records": 10, "max_bytes": 100_000, "max_wait_seconds": 1},
            },
            "sink": {
                "type": "iceberg",
                "catalog": catalog(tmp_path),
                "table": "lake.bike_status",
                **sink,
            },
        }
    )


def rows(tmp_path: Path) -> list[dict[str, Any]]:
    from pyiceberg.catalog import load_catalog

    table = load_catalog("arsenal", **catalog(tmp_path)).load_table(("lake", "bike_status"))
    return sorted(table.scan().to_arrow().to_pylist(), key=lambda r: r["id"])


def snapshots(tmp_path: Path) -> int:
    from pyiceberg.catalog import load_catalog

    table = load_catalog("arsenal", **catalog(tmp_path)).load_table(("lake", "bike_status"))
    return len(table.snapshots())


class Source:
    source_id = "test-source"

    def __init__(self, table: pa.Table, *, exhausted: bool = True) -> None:
        self.table = table
        self.exhausted = exhausted

    def poll(self, after: StreamPosition | None, limits: BatchLimits) -> MicroBatch:
        start = after or StreamPosition({})
        cursor = f"{start.value.get('cursor', '')}+" if not self.exhausted else "done"
        end = StreamPosition({"cursor": cursor, "_hasta_exhausted": self.exhausted})
        return MicroBatch(start, end, self.table, f"events-{cursor}", self.exhausted)

    def close(self) -> None:
        pass


class CrashAfterWrite:
    """The real Iceberg sink, then a crash before the runner can checkpoint."""

    def __init__(self, inner: PugioStreamingSink) -> None:
        self.inner = inner
        self.capabilities = inner.capabilities

    def write_batch(self, batch: CommittedBatch, table: pa.Table) -> OutputProof:
        self.inner.write_batch(batch, table)
        raise SystemExit("crash after the Iceberg commit")


def test_crash_after_commit_replays_without_a_second_append(tmp_path: Path) -> None:
    spec = iceberg_spec(tmp_path)
    store = StateStore(tmp_path / "state.db")
    source = Source(pa.table({"id": ["ST-1", "ST-2"], "bikes": [3, 0]}))

    first = StreamRunner(
        spec, source=source, sink=CrashAfterWrite(PugioStreamingSink(spec.sink)), store=store
    )
    with pytest.raises(SystemExit):
        first.run_once()
    first.close()
    assert store.checkpoint("bikes", "bikes") is None
    assert len(rows(tmp_path)) == 2

    second = StreamRunner(spec, source=source, store=store, owner_id="second")
    try:
        assert second.run_once().committed == 1
    finally:
        second.close()

    assert [r["id"] for r in rows(tmp_path)] == ["ST-1", "ST-2"]
    assert snapshots(tmp_path) == 1
    assert store.checkpoint("bikes", "bikes") is not None


def test_merge_key_keeps_the_latest_row_per_key(tmp_path: Path) -> None:
    spec = iceberg_spec(tmp_path, merge_key=["id"])
    store = StateStore(tmp_path / "state.db")
    for bikes in ([3, 0], [5, 1]):
        runner = StreamRunner(
            spec,
            source=Source(pa.table({"id": ["ST-1", "ST-2"], "bikes": bikes}), exhausted=False),
            store=store,
        )
        try:
            assert runner.run_once().committed == 1
        finally:
            runner.close()
    assert [(r["id"], r["bikes"]) for r in rows(tmp_path)] == [("ST-1", 5), ("ST-2", 1)]


def test_catalog_secrets_stay_out_of_identity_and_status(tmp_path: Path) -> None:
    a = iceberg_spec(tmp_path)
    b = StreamSpec.model_validate(
        a.model_dump(mode="json", by_alias=True)
        | {"sink": a.sink.model_dump() | {"catalog": {**catalog(tmp_path), "token": "rotated"}}}
    )
    assert a.revision_payload() == b.revision_payload()
    assert "token" not in str(b.revision_payload())
    assert sink_target(b) == "iceberg:lake.bike_status"


def test_outbox_cannot_write_to_iceberg(tmp_path: Path) -> None:
    raw = iceberg_spec(tmp_path).model_dump(mode="json", by_alias=True)
    raw["source"] = {
        "type": "database_outbox",
        "dialect": "postgres",
        "dsn_env": "PG_DSN",
        "table": "outbox",
        "key_column": "id",
    }
    with pytest.raises(ValidationError, match="duckdb or postgres"):
        StreamSpec.model_validate(raw)


def test_a_field_null_in_a_whole_batch_keeps_its_type(tmp_path: Path) -> None:
    # JSON decoding types each batch on its own: lat is a double in the first batch and Arrow
    # `null` in a batch where every station lacks it. Neither drift nor a contract breach.
    raw = iceberg_spec(tmp_path).model_dump(mode="json", by_alias=True)
    raw["schema_drift"] = "block"
    raw["contract"] = {
        "on_violation": "block",
        "allow_extra": True,
        "columns": [{"name": "bikes", "type": "int64", "nullable": True}],
    }
    spec = StreamSpec.model_validate(raw)
    store = StateStore(tmp_path / "state.db")
    batches = (
        pa.table({"id": ["ST-1"], "bikes": pa.array([None], pa.null()), "lat": [37.5]}),
        pa.table({"id": ["ST-2"], "bikes": [4], "lat": pa.array([None], pa.null())}),
    )
    for table in batches:
        runner = StreamRunner(spec, source=Source(table, exhausted=False), store=store)
        try:
            assert runner.run_once().committed == 1
        finally:
            runner.close()
    assert [(r["id"], r["bikes"], r["lat"]) for r in rows(tmp_path)] == [
        ("ST-1", None, 37.5),
        ("ST-2", 4, None),
    ]
