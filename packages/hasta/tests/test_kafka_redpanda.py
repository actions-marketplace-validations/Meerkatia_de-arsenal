"""Kafka source against a real broker (Redpanda): crashes while producers keep writing.

Real code paths end to end: confluent-kafka (librdkafka) through
``ConfluentKafkaClient``, ``KafkaSource``, ``StreamRunner``,
``PugioStreamingSink`` -> Parquet and the SQLite ledger. A producer thread
keeps writing synthetic orders to three partitions while runners crash after
the sink write and before the checkpoint commit. Every (partition, offset)
must land exactly once, and every crashed batch must be rewritten under the
same identity.
"""

from __future__ import annotations

import json
import random
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hasta.model import CommittedBatch
from hasta.runner import StreamRunner
from hasta.sink import PugioStreamingSink
from hasta.spec import StreamSpec

from arsenal_core.execution import OutputProof
from arsenal_core.state import StateStore

kafka = pytest.importorskip("confluent_kafka")
admin = pytest.importorskip("confluent_kafka.admin")
tc_kafka = pytest.importorskip("testcontainers.kafka")

REDPANDA_IMAGE = "redpandadata/redpanda:v25.2.10"
PARTITIONS = 3
TOTAL = 20_000
SEED = 20261222


@pytest.fixture(scope="module")
def bootstrap(require_docker: None) -> Iterator[str]:
    with tc_kafka.RedpandaContainer(REDPANDA_IMAGE) as container:
        yield container.get_bootstrap_server()


def create_topic(bootstrap: str, name: str) -> None:
    client = admin.AdminClient({"bootstrap.servers": bootstrap})
    for future in client.create_topics([admin.NewTopic(name, PARTITIONS, 1)]).values():
        future.result()


def produce(bootstrap: str, topic: str, ids: range, pause: float = 0.0) -> None:
    producer = kafka.Producer({"bootstrap.servers": bootstrap, "linger.ms": 5})
    rng = random.Random(ids.start)
    for i in ids:
        order = {
            "order_id": i,
            "customer": f"c{rng.randrange(500):03d}",
            "amount": round(rng.uniform(1, 300), 2),
            "status": rng.choice(["paid", "shipped", "refunded"]),
        }
        customer = str(order["customer"])
        producer.produce(topic, json.dumps(order).encode(), key=customer.encode())
        if pause and i % 500 == 0:
            producer.flush()
            time.sleep(pause)
    producer.flush()


def make_spec(tmp_path: Path, bootstrap: str, topic: str, lease: float = 60) -> StreamSpec:
    return StreamSpec.model_validate(
        {
            "name": "orders",
            "state_dir": str(tmp_path / "state"),
            "source": {"type": "kafka", "bootstrap_servers": bootstrap, "topic": topic},
            "stream": {
                "name": "orders",
                "poll_interval_seconds": 0.05,
                "batch": {"max_records": 700, "max_bytes": 10_000_000, "max_wait_seconds": 2},
                "checkpoint": {"lease_ttl_seconds": lease},
            },
            "sink": {"type": "parquet", "path": str(tmp_path / "out")},
        }
    )


class CrashingSink:
    def __init__(self, inner: PugioStreamingSink, rng: random.Random) -> None:
        self.inner = inner
        self.capabilities = inner.capabilities
        self.rng = rng
        self.writes: list[str] = []
        self.crashes = 0

    def write_batch(self, batch: CommittedBatch, table: pa.Table) -> OutputProof:
        proof = self.inner.write_batch(batch, table)
        self.writes.append(batch.batch_id)
        if self.crashes < 8 and self.rng.random() < 0.3:
            self.crashes += 1
            raise SystemExit("simulated crash after the sink write")
        return proof


def output_rows(out: Path) -> list[dict[str, Any]]:
    files = sorted(out.rglob("*.parquet"))
    tables: list[pa.Table] = [pq.read_table(f) for f in files]  # pyright: ignore[reportUnknownMemberType]
    return [row for table in tables for row in table.to_pylist()]


def test_exactly_once_through_crashes_while_producers_write(tmp_path: Path, bootstrap: str) -> None:
    topic = "orders-crash"
    create_topic(bootstrap, topic)
    produce(bootstrap, topic, range(0, TOTAL // 2))
    late = threading.Thread(target=produce, args=(bootstrap, topic, range(TOTAL // 2, TOTAL), 0.05))
    late.start()

    spec = make_spec(tmp_path, bootstrap, topic)
    store = StateStore(tmp_path / "state" / "orders.db")
    sink = CrashingSink(PugioStreamingSink(spec.sink), random.Random(SEED))
    deadline = time.monotonic() + 120
    rows = 0
    while time.monotonic() < deadline:
        runner = StreamRunner(spec, sink=sink, store=store, sleep=lambda _: None)
        try:
            runner.run(max_batches=5)
        except SystemExit:
            pass
        finally:
            runner.close()
        rows = store.stream_batch_summary("orders", "orders").rows
        if rows >= TOTAL and not late.is_alive():
            break
    late.join()

    out = output_rows(tmp_path / "out")
    keys = [(r["_kafka_partition"], r["_kafka_offset"]) for r in out]
    assert len(keys) == len(set(keys)), "a batch was written twice"
    assert sorted(r["order_id"] for r in out) == list(range(TOTAL))
    assert sink.crashes > 0
    # A crashed batch is followed by a rewrite of the same identity.
    assert len(sink.writes) == len(set(sink.writes)) + sink.crashes


def test_cli_resumes_after_kill_9(tmp_path: Path, bootstrap: str) -> None:
    if sys.platform == "win32":
        pytest.skip("POSIX signals")
    topic = "orders-kill"
    create_topic(bootstrap, topic)
    produce(bootstrap, topic, range(0, 5_000))
    spec_path = tmp_path / "stream.yaml"
    spec_path.write_text(
        json.dumps(
            make_spec(tmp_path, bootstrap, topic, lease=8).model_dump(mode="json", by_alias=True)
        ),
        encoding="utf-8",
    )
    hasta = [sys.executable, "-c", "from hasta.cli import app; app()"]
    for _ in range(2):
        process = subprocess.Popen([*hasta, "run", str(spec_path)])
        time.sleep(1.5)
        process.kill()
        process.wait()
        time.sleep(8.5)  # a killed runner's lease expires; nothing else frees it
    produce(bootstrap, topic, range(5_000, 6_000))
    subprocess.run([*hasta, "run", str(spec_path), "--max-batches", "20"], check=True)

    out = output_rows(tmp_path / "out")
    keys = [(r["_kafka_partition"], r["_kafka_offset"]) for r in out]
    assert len(keys) == len(set(keys))
    assert sorted(r["order_id"] for r in out) == list(range(6_000))


def test_exactly_once_into_iceberg_through_crashes(tmp_path: Path, bootstrap: str) -> None:
    """Kafka straight into an Iceberg table: one snapshot per batch, none twice."""

    pytest.importorskip("pyiceberg")
    pytest.importorskip("sqlalchemy")
    from pyiceberg.catalog import load_catalog

    topic = "orders-iceberg"
    total = 5_000
    create_topic(bootstrap, topic)
    produce(bootstrap, topic, range(total))
    (tmp_path / "warehouse").mkdir()
    catalog = {
        "type": "sql",
        "uri": f"sqlite:///{(tmp_path / 'catalog.db').as_posix()}",
        "warehouse": (tmp_path / "warehouse").as_posix(),
    }
    raw = make_spec(tmp_path, bootstrap, topic).model_dump(mode="json", by_alias=True)
    raw["sink"] = {"type": "iceberg", "catalog": catalog, "table": "lake.orders"}
    spec = StreamSpec.model_validate(raw)
    store = StateStore(tmp_path / "state" / "orders.db")
    sink = CrashingSink(PugioStreamingSink(spec.sink), random.Random(SEED))
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        runner = StreamRunner(spec, sink=sink, store=store, sleep=lambda _: None)
        try:
            runner.run(max_batches=3)
        except SystemExit:
            pass
        finally:
            runner.close()
        if store.stream_batch_summary("orders", "orders").rows >= total:
            break

    table = load_catalog("arsenal", **catalog).load_table(("lake", "orders"))
    out = table.scan().to_arrow().to_pylist()
    keys = [(r["_kafka_partition"], r["_kafka_offset"]) for r in out]
    assert len(keys) == len(set(keys)), "a batch was appended twice"
    assert sorted(r["order_id"] for r in out) == list(range(total))
    assert sink.crashes > 0
    # Every committed batch is exactly one snapshot, crashes included.
    assert len(table.snapshots()) == len(set(sink.writes))


def test_bad_messages_and_backlog_on_a_real_broker(tmp_path: Path, bootstrap: str) -> None:
    """Broken messages are set aside while good ones land; status counts what still waits."""

    topic = "orders-bad"
    create_topic(bootstrap, topic)
    produce(bootstrap, topic, range(1_000))
    producer = kafka.Producer({"bootstrap.servers": bootstrap})
    for value in (b"not json", b"[]", b'{"order_id": "abc"}', b"\xff"):
        producer.produce(topic, value)
    producer.flush()
    produce(bootstrap, topic, range(1_000, 2_000))

    raw = make_spec(tmp_path, bootstrap, topic).model_dump(mode="json", by_alias=True)
    raw["source"]["on_bad_message"] = "quarantine"
    raw["contract"] = {
        "on_violation": "block",
        "allow_extra": True,
        "columns": [{"name": "order_id", "type": "int64", "nullable": False}],
    }
    spec_path = tmp_path / "stream.yaml"
    spec_path.write_text(json.dumps(raw), encoding="utf-8")
    hasta = [sys.executable, "-c", "from hasta.cli import app; app()"]

    def status(*options: str) -> dict[str, Any]:
        command = [*hasta, "status", str(spec_path), *options]
        return json.loads(subprocess.run(command, check=True, capture_output=True).stdout)

    before = status()
    assert before["backlog"]["records_behind"] == 2_004
    assert before["backlog"]["oldest_waiting_seconds"] is not None

    subprocess.run([*hasta, "run", str(spec_path), "--max-batches", "8"], check=True)

    assert sorted(r["order_id"] for r in output_rows(tmp_path / "out")) == list(range(2_000))
    after = status()
    assert after["backlog"]["records_behind"] == 0
    assert after["batches"]["dlq_messages"] == 4
    assert after["health"]["alert"] is True
    assert "backlog" not in status("--offline")
