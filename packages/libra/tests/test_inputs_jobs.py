"""Models nothing changed for are left alone, and unrelated ones may run at the same time."""

from __future__ import annotations

import json
import random
import threading
import time
from pathlib import Path
from typing import Any

import duckdb
import pytest
import sqlglot
from _snapshots import SnapshotDuckDB
from sqlglot import exp

from arsenal_core.errors import FatalError
from libra.inputs import find_inputs, same_table
from libra.publish import load_spec, publish
from libra.schedule import run_all

MIN = 60_000
SQL = {
    "per_5m": """SELECT station, CAST(floor(at_ms / 300000) AS BIGINT) * 300000 AS bucket_ms,
  count(*) AS readings, max(bikes) AS bikes
FROM raw GROUP BY station, CAST(floor(at_ms / 300000) AS BIGINT) * 300000""",
    "latest": """WITH last AS (
  SELECT station, max(bucket_ms) AS bucket_ms FROM per_5m GROUP BY station
)
SELECT station, p.bikes FROM per_5m p JOIN last USING (station, bucket_ms)""",
    "prices": "SELECT item, max(price) AS price FROM raw_prices GROUP BY item",
    "joined": """SELECT l.station, l.bikes, p.price
FROM latest l LEFT JOIN prices p ON p.item = l.station""",
}
KEYS = {"per_5m": ["station", "bucket_ms"], "latest": ["station"], "prices": ["item"]}


class City:
    """Four models over two sources: per_5m -> latest -> joined <- prices."""

    def __init__(self, root: Path, sql: dict[str, str] = SQL) -> None:
        self.root = root
        self.db = str(root / "w.duckdb")
        self.sql_of = dict(sql)
        self.changes: dict[str, Any] = {}
        self.write("CREATE TABLE raw (station INT, at_ms BIGINT, bikes INT)", "raw")
        self.write("CREATE TABLE raw_prices (item INT, price INT)", "raw_prices")
        self.write(
            "INSERT INTO raw SELECT s, m * 60000, 5 FROM range(20) a(s), range(60) b(m)", "raw"
        )
        self.write("INSERT INTO raw_prices SELECT i, i FROM range(20) t(i)", "raw_prices")

    def write(self, statement: str, table: str, op: str | None = "append") -> None:
        writer = SnapshotDuckDB(self.db)
        writer.rows(statement)
        if op is not None:
            writer.commit(table, op)
        writer.close()

    def run(self, **options: Any) -> dict[str, str]:
        models: list[dict[str, Any]] = []
        for name, query in self.sql_of.items():
            text = f"CREATE OR REPLACE TABLE {name} USING iceberg AS\n{query}\n"
            (self.root / f"{name}.sql").write_text(text, encoding="utf-8")
            model: dict[str, Any] = {
                "sql": f"{name}.sql",
                "key": KEYS.get(name, []),
                "accept": ["rows_drop_pct"],
            }
            if name == "per_5m":
                model["incremental"] = {
                    "source": "raw",
                    "time": "at_ms",
                    "window": "5m",
                    "bucket": "bucket_ms",
                }
            models.append({**model, **self.changes.get(name, {})})
        body = {
            "name": "city",
            "state_dir": str(self.root / "state"),
            "engine": {"type": "spark"},
            "models": models,
        }
        path = self.root / "models.yaml"
        path.write_text(json.dumps(body), encoding="utf-8")
        self.writer = options.pop("writer", None) or SnapshotDuckDB(self.db)
        self.last = publish(load_spec(path), self.root, writer=self.writer, **options)
        assert [o.table for o in self.last] == list(self.sql_of)  # as listed, whatever ran first
        return {o.table: o.status for o in self.last}

    def rebuilt(self, **options: Any) -> set[str]:
        """The models that were published; the others must say that nothing was new."""

        statuses = self.run(**options)
        assert set(statuses.values()) <= {"published", "unchanged"}, [o.reasons for o in self.last]
        return {name for name, status in statuses.items() if status == "published"}

    def assert_equals_a_full_build(self) -> None:
        with duckdb.connect(self.db) as db:
            for name, query in self.sql_of.items():
                for a, b in ((query, f"FROM {name}"), (f"FROM {name}", query)):
                    assert db.execute(f"({a}) EXCEPT ALL ({b})").fetchall() == [], name


@pytest.fixture
def city(tmp_path: Path) -> City:
    city = City(tmp_path)
    assert city.rebuilt() == set(SQL)
    assert city.rebuilt() == set()
    return city


def test_only_models_behind_a_changed_table_are_built(city: City) -> None:
    assert not any(s.startswith("CREATE") for s in city.writer.ran)

    city.write("INSERT INTO raw_prices VALUES (3, 99)", "raw_prices")
    assert city.rebuilt() == {"prices", "joined"}
    city.write(f"INSERT INTO raw VALUES (1, {61 * MIN}, 9)", "raw")
    assert city.rebuilt() == {"per_5m", "latest", "joined"}
    # A compaction rewrites files and keeps the rows, in a source as in a result.
    for table in ("raw", "raw_prices", "prices", "joined"):
        city.write("SELECT 1", table, "replace")
    assert city.rebuilt() == set()
    city.write("DELETE FROM raw_prices WHERE item = 3", "raw_prices", "delete")
    assert city.rebuilt() == {"prices", "joined"}
    city.assert_equals_a_full_build()


@pytest.mark.parametrize("jobs", [1, 3])
@pytest.mark.parametrize("seed", [1, 2])
def test_any_mix_of_changes_ends_equal_to_a_full_build(city: City, seed: int, jobs: int) -> None:
    pick = random.Random(seed)
    for _ in range(8):
        for _ in range(pick.randint(0, 2)):
            station, minute = pick.randint(0, 19), pick.randint(-60, 90)
            statement, table, op = pick.choice(
                [
                    (
                        f"INSERT INTO raw VALUES ({station}, {minute * MIN}, {minute + 60})",
                        "raw",
                        "append",
                    ),
                    (
                        f"INSERT INTO raw_prices VALUES ({station}, {minute + 60})",
                        "raw_prices",
                        "append",
                    ),
                    (f"DELETE FROM raw WHERE station = {station}", "raw", "delete"),
                    (f"DELETE FROM raw_prices WHERE item = {station}", "raw_prices", "delete"),
                    (f"DELETE FROM prices WHERE item = {station}", "prices", "delete"),
                    ("SELECT 1", pick.choice(["raw", "raw_prices", *SQL]), "replace"),
                ]
            )
            city.write(statement, table, op)
        city.rebuilt(jobs=jobs)
        city.assert_equals_a_full_build()


def test_a_model_that_may_give_another_answer_is_built(city: City) -> None:
    assert city.rebuilt(full=True) == set(SQL)

    city.write("DELETE FROM prices WHERE item = 1", "prices", "delete")  # not by libra
    assert city.rebuilt() == {"prices", "joined"}

    city.write("ALTER TABLE raw_prices ADD COLUMN unit TEXT", "raw_prices", None)  # no snapshot
    assert city.rebuilt() == {"prices"} | {"joined"}

    city.changes["prices"] = {"block_on": ["rows_after<2"]}  # a rule to try on the same rows
    assert "prices" in city.rebuilt()

    city.sql_of["prices"] = city.sql_of["prices"].replace("max", "min")
    assert "prices" in city.rebuilt()

    city.changes["prices"] = {"skip_unchanged": False}
    assert [("prices" in city.rebuilt()) for _ in range(2)] == [True, True]


def test_unknown_inputs_and_moving_answers_are_never_skipped(tmp_path: Path) -> None:
    city = City(
        tmp_path,
        {
            "today": "SELECT item, current_date AS day FROM raw_prices",
            "viewed": "SELECT item FROM cheap",
            "made": "SELECT * FROM range(3)",
        },
    )
    city.write("CREATE VIEW cheap AS SELECT * FROM raw_prices WHERE price < 5", "cheap", None)
    for _ in range(2):
        assert city.rebuilt() == {"today", "viewed", "made"}


def test_a_blocked_model_is_tried_again_although_its_source_is_the_same(city: City) -> None:
    city.write("INSERT INTO raw_prices VALUES (NULL, 1)", "raw_prices")
    for _ in range(2):
        statuses = city.run()
        assert (statuses["prices"], statuses["joined"]) == ("blocked", "skipped")
        assert statuses["latest"] == "unchanged"


@pytest.mark.parametrize(
    ("query", "tables", "complete"),
    [
        ("WITH x AS (SELECT * FROM x) SELECT * FROM x", {"x"}, True),
        (
            "WITH a AS (SELECT * FROM b), b AS (SELECT * FROM c) SELECT * FROM a, b",
            {"b", "c"},
            True,
        ),
        (
            "SELECT (SELECT max(i) FROM m) FROM Lab.`N` WHERE i IN (SELECT i FROM o)",
            {"m", "lab.n", "o"},
            True,
        ),
        ("SELECT * FROM t VERSION AS OF 'dev'", {"t"}, False),
        ("SELECT * FROM t TABLESAMPLE (10 PERCENT)", {"t"}, False),
        ("SELECT * FROM read_files('/x')", None, False),
        ("SELECT * FROM a JOIN a ON true", {"a"}, False),  # sqlglot cannot tell them apart
    ],
)
def test_the_tables_a_query_reads(query: str, tables: set[str] | None, complete: bool) -> None:
    found = find_inputs(sqlglot.parse_one(query, read="spark", into=exp.Select), "spark")
    assert found.complete is complete
    assert tables is None or set(found.tables) == tables


@pytest.mark.parametrize("call", ["now()", "localtimestamp", "reflect('a', 'b')", "rand(1)"])
def test_queries_that_answer_differently_on_the_same_rows(call: str) -> None:
    query = sqlglot.parse_one(f"SELECT a, {call} FROM t", read="spark", into=exp.Select)
    assert not find_inputs(query, "spark").stable


def test_short_names_can_mean_the_same_table() -> None:
    assert same_table("seoul.trips", "lab.seoul.trips")
    assert not same_table("seoul.trips", "lab.busan.trips")


class Watched(SnapshotDuckDB):
    """Notes which models are being built at the same moment."""

    lock = threading.Lock()

    def __init__(self, path: str) -> None:
        super().__init__(path)
        self.busy: set[str] = set()
        self.together: set[frozenset[str]] = set()

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        built = sql.startswith("CREATE OR REPLACE TABLE") and "__libra_audit` USING" in sql
        name = sql.split()[4].strip("`").removesuffix("__libra_audit")
        if not built:
            return super().rows(sql)
        with self.lock:
            self.busy.add(name)
            self.together |= {frozenset((name, other)) for other in self.busy - {name}}
        time.sleep(0.2)
        try:
            return super().rows(sql)
        finally:
            with self.lock:
                self.busy.discard(name)


def test_unrelated_models_run_together_and_related_ones_in_order(tmp_path: Path) -> None:
    city = City(tmp_path)
    watched = Watched(city.db)
    assert city.rebuilt(writer=watched, jobs=4) == set(SQL)
    # `joined` waits for the two chains; `latest` waits for `per_5m`.
    assert watched.together <= {
        frozenset(("per_5m", "prices")),
        frozenset(("latest", "prices")),
    }
    assert frozenset(("per_5m", "prices")) in watched.together
    city.assert_equals_a_full_build()


def test_a_model_that_reads_a_view_runs_alone(tmp_path: Path) -> None:
    """The view may read a table that another model writes, which its name does not tell."""

    city = City(
        tmp_path, {"prices": SQL["prices"], "seen": "SELECT * FROM v", "last": "SELECT * FROM raw"}
    )
    city.write("CREATE TABLE prices AS SELECT * FROM raw_prices", "prices", None)
    city.write("CREATE VIEW v AS SELECT item FROM prices", "v", None)
    watched = Watched(city.db)
    city.rebuilt(writer=watched, jobs=4)
    assert watched.together == set()


def test_a_blocked_model_stops_the_ones_that_read_it_with_jobs(city: City) -> None:
    city.write("INSERT INTO raw_prices VALUES (NULL, 1)", "raw_prices")
    city.write(f"INSERT INTO raw VALUES (1, {61 * MIN}, 9)", "raw")
    statuses = city.run(jobs=3)
    assert statuses == {
        "per_5m": "published",
        "latest": "published",
        "prices": "blocked",
        "joined": "skipped",
    }


def test_duckdb_publishes_one_at_a_time(tmp_path: Path) -> None:
    (tmp_path / "a.sql").write_text("CREATE OR REPLACE TABLE a AS SELECT 1 AS x", encoding="utf-8")
    engine = {"type": "duckdb", "database": str(tmp_path / "w.duckdb")}
    body = {"name": "x", "engine": engine, "jobs": 2, "models": [{"sql": "a.sql"}]}
    (tmp_path / "m.yaml").write_text(json.dumps(body), encoding="utf-8")
    with pytest.raises(FatalError, match="only engine.type: spark"):
        publish(load_spec(tmp_path / "m.yaml"), tmp_path)


def test_after_an_error_the_running_ones_finish_and_nothing_new_starts() -> None:
    reported: list[int] = []

    def start(index: int) -> Any:
        def work() -> int:
            time.sleep(0.1 * index)
            if index == 0:
                raise RuntimeError("no")
            return index

        return work

    with pytest.raises(RuntimeError, match="no"):
        run_all([set(), set(), set(), {1}], 2, start, lambda i, _: reported.append(i))
    assert reported == [1]
