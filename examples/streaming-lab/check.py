"""Check the streaming lab end to end, through fons only.

    python examples/streaming-lab/check.py            # after ./lab.sh feed, stream, transform

1. Every message on each feed's topic is in its raw table exactly once: the row count
   equals the topic's message count (sum of partition high watermarks), and no
   (partition, offset) appears twice. Feeds whose topic does not exist yet are skipped.
2. Spark and DuckDB give the same answer: the table Spark built from
   sql/bike_station_5m.sql (read back over Spark Connect, fons source `spark`) is compared
   row by row with the same SELECT run by DuckDB on the raw table (fons source `lab`, the
   Iceberg catalog).
3. The same for sql/bike_shortage.sql, on the table Spark built.
4. commerce and parking (Spark-only SQL, get_json_object): DuckDB reads the table Spark built
   and its readings add up to the raw row count, so no raw row was lost or counted twice.

Prints one JSON line with the numbers, and exits 1 if any check fails. Needs the fons binary
(with the iceberg kind and the fons-spark plugin) and FONS_HOME pointing at the lab's sources,
as ./lab.sh sets it.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent
FONS = os.environ.get("FONS", "fons")


def pull(sql: str, on: str | None = None) -> list[tuple[object, ...]]:
    """Run one query through fons and read the Parquet it writes."""

    with tempfile.TemporaryDirectory(prefix="lab-check-") as tmp:
        out = Path(tmp) / "out.parquet"
        command = [FONS, "pull", *(["--on", on] if on else []), sql, "-o", str(out)]
        done = subprocess.run(command, capture_output=True, text=True, check=False)
        if done.returncode != 0:
            sys.exit(f"fons failed: {done.stderr.strip()}\n  query: {sql}")
        return duckdb.sql(f"SELECT * FROM read_parquet('{out}') ORDER BY ALL").fetchall()


def select_of(path: Path) -> str:
    """The SELECT inside a CREATE ... AS SELECT model file, comments dropped."""

    text = "\n".join(line for line in path.read_text().splitlines() if not line.startswith("--"))
    match = re.search(r"\bAS\s+(SELECT\b.*)", text, re.IGNORECASE | re.DOTALL)
    if match is None:
        sys.exit(f"{path}: no AS SELECT found")
    return match.group(1).strip().rstrip(";")


FEEDS = {
    "bike": ("seoul.bike_status", "bike_status_raw", None),
    "commerce": ("seoul.commerce_status", "commerce_status_raw", "commerce_area_10m"),
    "parking": ("seoul.parking_status", "parking_status_raw", "parking_free_5m"),
    "culture": ("seoul.culture_events", "culture_events_raw", None),
    "prices": ("seoul.market_prices", "market_prices_raw", None),
}


def topic_messages(bootstrap: str, topic: str) -> int | None:
    """Messages on the topic, or None when the topic does not exist."""

    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "lab-check"})
    try:
        topics = consumer.list_topics(timeout=10).topics
        if topic not in topics:
            return None
        total = 0
        for p in topics[topic].partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            total += high - low
        return total
    finally:
        consumer.close()


def main() -> int:
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")
    results: dict[str, object] = {}
    failures: list[str] = []

    for feed, (topic, raw, model) in FEEDS.items():
        messages = topic_messages(bootstrap, topic)
        if messages is None:
            continue
        [(rows, distinct)] = pull(
            "SELECT count(*), count(DISTINCT (_kafka_partition, _kafka_offset)) "
            f"FROM lab.seoul.{raw}"
        )
        results[feed] = {
            "topic_messages": messages,
            "raw_rows": rows,
            "raw_distinct_offsets": distinct,
        }
        if rows != messages:
            failures.append(f"{feed}: raw table has {rows} rows, topic has {messages} messages")
        if distinct != rows:
            failures.append(f"{feed}: {rows - int(distinct)} messages were written twice")  # type: ignore[arg-type]
        if model is not None:
            [(readings,)] = pull(f"SELECT CAST(sum(readings) AS BIGINT) FROM lab.seoul.{model}")
            results[feed]["model_readings"] = readings  # type: ignore[index]
            if readings != rows:
                failures.append(f"{feed}: {model} counts {readings} readings, raw has {rows} rows")
    if "bike" not in results:
        failures.append("no bike feed: run ./lab.sh feed bike first")

    for name, table in (("bike_station_5m", "bike_station_5m"), ("bike_shortage", "bike_shortage")):
        select = select_of(HERE / "sql" / f"{name}.sql")
        spark = pull(f"SELECT * FROM lab.seoul.{table}", on="spark")
        duck = pull(select)
        results[f"{name}_rows_spark"] = len(spark)
        results[f"{name}_rows_duckdb"] = len(duck)
        same = [tuple(map(str, r)) for r in spark] == [tuple(map(str, r)) for r in duck]
        results[f"{name}_same"] = same
        if not same:
            failures.append(f"{name}: Spark and DuckDB differ")

    results["ok"] = not failures
    print(json.dumps(results))
    for failure in failures:
        print(f"FAIL {failure}", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
