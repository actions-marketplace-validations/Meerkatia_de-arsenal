"""Incremental models: rebuild the windows new rows fall in, and nothing else changes."""

from __future__ import annotations

import json
import random
import re
from pathlib import Path
from typing import Any

import duckdb
import pytest
from pydantic import ValidationError
from typer.testing import CliRunner

from arsenal_core.errors import FatalError
from libra.cli import app
from libra.incremental import MAX_RANGES, Range, Snapshot, join_windows, operations_since
from libra.publish import ModelSpec, load_spec, parse_model, publish
from libra.writers import DuckDBWriter, SparkWriter

MIN = 60_000
T0 = 1_800_000_000_000  # the start of a 5-minute window
SQL = """CREATE OR REPLACE TABLE per_5m USING iceberg AS
SELECT
  station,
  CAST(floor(at_ms / 300000) AS BIGINT) * 300000 AS bucket_ms,
  count(*) AS readings,
  max(bikes) AS bikes
FROM raw  -- appended by the stream
GROUP BY station, CAST(floor(at_ms / 300000) AS BIGINT) * 300000
"""
INCREMENTAL = {"source": "raw", "time": "at_ms", "window": "5m", "bucket": "bucket_ms"}


class SnapshotDuckDB(DuckDBWriter):
    """DuckDB with the parts of Iceberg that incremental models use: a snapshot is a copy."""

    def __init__(self, path: str) -> None:
        super().__init__(path)
        self.ran: list[str] = []
        super().rows("CREATE SEQUENCE IF NOT EXISTS ids START 100")
        super().rows("CREATE TABLE IF NOT EXISTS log (t TEXT, id BIGINT, parent BIGINT, op TEXT)")

    def commit(self, table: str, op: str) -> None:
        [(new,)] = super().rows("SELECT nextval('ids')")
        parent = self.snapshot(table)
        super().rows(f"INSERT INTO log VALUES ('{table}', {new}, {parent or 'NULL'}, '{op}')")
        super().rows(f"CREATE TABLE {table}__at_{new} AS SELECT * FROM {table}")

    def _translate(self, sql: str) -> str:
        sql = sql.replace("`", '"').replace(" USING iceberg", "")
        return re.sub(r"(\w+) VERSION AS OF (\d+)", r"\1__at_\2", sql)

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        self.ran.append(sql)
        found = super().rows(self._translate(sql))
        if made := re.match(r"CREATE OR REPLACE TABLE (\w+) USING", sql):
            self.commit(made[1], "overwrite")
        elif merged := re.match(r"MERGE INTO (\w+)", sql):
            self.commit(merged[1], "overwrite")
        return found

    def columns(self, sql: str) -> Any:
        return super().columns(self._translate(sql))

    def exists(self, table: str) -> bool:
        return super().exists(self._translate(table))

    def snapshot(self, table: str) -> str | None:
        found = super().rows(f"SELECT max(id) FROM log WHERE t = '{table}'")
        return None if found[0][0] is None else str(found[0][0])

    def snapshots(self, table: str) -> list[Snapshot]:
        found = super().rows(f"SELECT id, parent, op FROM log WHERE t = '{table}'")
        return [Snapshot(str(i), None if p is None else str(p), op) for i, p, op in found]

    def appended_windows(
        self, table: str, start: str, end: str, time: str, width: int
    ) -> list[int | None]:
        window = f"CAST(floor({time} / {width}) AS BIGINT) * {width}"
        new = f"SELECT * FROM {table}__at_{end} EXCEPT ALL SELECT * FROM {table}__at_{start}"
        return [r[0] for r in super().rows(f"SELECT DISTINCT {window} FROM ({new})")]

    def hold(self, name: str, sql: str) -> None:
        super().rows(self._translate(f"CREATE OR REPLACE TEMP TABLE {name} AS {sql}"))

    def release(self) -> None:
        for name in ("libra_held_before", "libra_held_after"):
            super().rows(f"DROP TABLE IF EXISTS {name}")


class Lab:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.db = str(root / "w.duckdb")
        self.spec = root / "models.yaml"
        self.model(SQL)
        self.write("CREATE TABLE raw (station INT, at_ms BIGINT, bikes INT)")

    def model(self, sql: str, **changes: Any) -> None:
        (self.root / "m.sql").write_text(sql, encoding="utf-8")
        entry = {"sql": "m.sql", "key": ["station", "bucket_ms"], "incremental": INCREMENTAL}
        body = {
            "name": "lab",
            "state_dir": str(self.root / "state"),
            "engine": {"type": "spark"},
            "models": [{**entry, **changes}],
        }
        self.spec.write_text(json.dumps(body), encoding="utf-8")

    def write(self, statement: str, op: str = "append", table: str = "raw") -> None:
        writer = SnapshotDuckDB(self.db)
        writer.rows(statement)
        writer.commit(table, op)
        writer.close()

    def poll(self, *minutes: int, bikes: str = "5", stations: int = 20) -> None:
        """One reading per station at each minute after T0."""

        values = ", ".join(f"({T0 + m * MIN + 7})" for m in minutes)
        self.write(
            f"INSERT INTO raw SELECT s, t, {bikes} FROM range({stations}) r(s), "
            f"(VALUES {values}) v(t)"
        )

    def sql(self, statement: str) -> list[tuple[Any, ...]]:
        with duckdb.connect(self.db) as con:
            return con.execute(statement).fetchall()

    def run(self, **options: Any) -> Any:
        self.writer = SnapshotDuckDB(self.db)
        [outcome] = publish(load_spec(self.spec), self.root, writer=self.writer, **options)
        self.last = outcome
        return outcome

    def merges(self) -> int:
        return sum(s.startswith("MERGE") for s in self.writer.ran)

    def assert_equals_a_full_build(self) -> None:
        query = SQL.split(" AS\n", 1)[1]
        for a, b in ((query, "SELECT * FROM per_5m"), ("SELECT * FROM per_5m", query)):
            assert self.sql(f"({a}) EXCEPT ALL ({b})") == []


@pytest.fixture
def lab(tmp_path: Path) -> Lab:
    """Two hours of readings, published once."""

    lab = Lab(tmp_path)
    lab.poll(*range(0, 120, 2))
    first = lab.run()
    assert (first.status, first.mode, first.why_full) == ("published", "full", "first build")
    return lab


def test_new_and_late_rows_rebuild_only_their_windows(lab: Lab) -> None:
    lab.poll(121, 126)
    lab.poll(3, bikes="99")  # two hours late
    done = lab.run()

    assert (done.status, done.mode) == ("published", "incremental")
    assert done.stretches == [(T0, T0 + 5 * MIN), (T0 + 120 * MIN, T0 + 130 * MIN)]
    assert lab.sql("SELECT max(bikes) FROM per_5m WHERE bucket_ms = " + str(T0)) == [(99,)]
    assert (lab.merges(), len(lab.sql("FROM per_5m"))) == (1, 26 * 20)
    lab.assert_equals_a_full_build()
    # The rest of the source was not read: every read of it names the windows.
    [built] = [s for s in lab.writer.ran if "__libra_audit` USING" in s]
    assert f"`at_ms` >= {T0} AND `at_ms` < {T0 + 5 * MIN}" in built
    assert "per_5m__libra_audit" not in {r[0] for r in lab.sql("SHOW TABLES")}


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_any_mix_of_changes_ends_equal_to_a_full_build(lab: Lab, seed: int) -> None:
    pick = random.Random(seed)
    lab.model(SQL, accept=["rows_drop_pct"])
    for step in range(8):
        change = pick.choice(["poll", "poll", "poll", "poll", "compact", "delete"])
        if change == "poll":
            minutes = [pick.randint(-300, 120 + 7 * step) for _ in range(pick.randint(1, 5))]
            lab.poll(*minutes, bikes=str(pick.randint(0, 99)), stations=pick.randint(1, 20))
        elif change == "compact":
            lab.write("SELECT 1", "replace", pick.choice(["raw", "per_5m"]))
        else:
            lab.write(f"DELETE FROM raw WHERE station = {pick.randint(0, 19)}", "delete")
        assert lab.run().status in ("published", "unchanged")
        lab.assert_equals_a_full_build()


def test_nothing_new_changes_nothing(lab: Lab) -> None:
    before = lab.sql("SELECT max(id) FROM log WHERE t = 'per_5m'")
    assert lab.run().status == "unchanged"
    assert not any(s.startswith("CREATE") for s in lab.writer.ran)
    # A compaction makes a new snapshot of the same rows, on either side.
    lab.write("SELECT 1", op="replace")
    lab.write("SELECT 1", op="replace", table="per_5m")
    assert lab.run().status == "unchanged"
    lab.poll(121)
    assert lab.run().mode == "incremental"
    assert lab.sql("SELECT max(id) FROM log WHERE t = 'per_5m'") > before
    lab.assert_equals_a_full_build()


def test_a_key_its_window_no_longer_has_is_removed(lab: Lab) -> None:
    having = SQL.replace("GROUP BY station,", "WHERE bikes < 50 GROUP BY station,")
    lab.model(having.rstrip() + " HAVING count(*) < 4")
    lab.run()
    rows = len(lab.sql("FROM per_5m"))
    lab.poll(1, 3, stations=1)  # station 0 now has more than 3 readings in the first window
    assert (lab.run().status, lab.last.mode) == ("published", "incremental")
    assert len(lab.sql("FROM per_5m")) == rows - 1
    assert lab.sql(f"FROM per_5m WHERE station = 0 AND bucket_ms = {T0}") == []


@pytest.mark.parametrize(
    ("method", "args", "why"),
    [
        ("model", (SQL.replace("max(bikes)", "min(bikes)"),), "the model changed"),
        (
            "write",
            ("DELETE FROM raw WHERE station = 1", "delete"),
            "the source had a delete, not only appends",
        ),
        (
            "write",
            ("DELETE FROM per_5m WHERE station = 1", "delete", "per_5m"),
            "the table was written by something else since",
        ),
        (
            "write",
            ("DELETE FROM log WHERE t = 'raw'",),
            "the source snapshot it was built from has expired",
        ),
        ("write", ("INSERT INTO raw VALUES (1, NULL, 1)",), "new rows have no at_ms"),
        (
            "poll",
            tuple(range(0, -10 * MAX_RANGES, -10)),
            f"new rows fall in {MAX_RANGES + 1} separate stretches of time",
        ),
    ],
)
def test_when_in_doubt_everything_is_rebuilt(
    lab: Lab, method: str, args: tuple[Any, ...], why: str
) -> None:
    lab.poll(121)
    getattr(lab, method)(*args)
    done = lab.run(accept=["null_keys"])
    assert (done.status, done.mode, done.why_full) == ("published", "full", why)
    assert lab.merges() == 0
    if "changed" not in why:
        lab.assert_equals_a_full_build()


def test_a_crash_after_the_merge_only_costs_a_full_rebuild(
    lab: Lab, monkeypatch: pytest.MonkeyPatch
) -> None:
    lab.poll(121)

    def crash(*_: object) -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patch, pytest.raises(KeyboardInterrupt):
        patch.setattr("libra.publish._record", crash)
        lab.run()
    assert lab.merges() == 1
    assert lab.run().why_full == "the table was written by something else since"
    lab.assert_equals_a_full_build()


def test_an_empty_column_in_new_windows_is_blocked_and_retried(lab: Lab) -> None:
    """The windows are new, so only the ones before them show that bikes had values."""

    lab.poll(125, 130, bikes="NULL")
    before = lab.sql("FROM per_5m ORDER BY ALL")
    blocked = lab.run()
    assert (blocked.status, blocked.mode) == ("blocked", "incremental")
    assert blocked.reasons == ["columns_emptied>0: bikes (in all 40 new rows)"]
    assert lab.sql("FROM per_5m ORDER BY ALL") == before

    lab.poll(131)
    accepted = lab.run(accept=["columns_emptied"])
    assert accepted.status == "published"
    assert accepted.stretches == [(T0 + 125 * MIN, T0 + 135 * MIN)]
    lab.assert_equals_a_full_build()


def test_losing_most_of_the_rebuilt_rows_is_blocked(lab: Lab) -> None:
    """Measured on the rebuilt windows; the unchanged ones beside them would hide it."""

    fragile = "CAST(floor(at_ms / 300000) AS BIGINT) * 300000 HAVING max(bikes) < 50\n"
    lab.model(SQL.rsplit("CAST", 1)[0] + fragile)
    lab.run()
    lab.poll(1, bikes="99", stations=12)
    assert (lab.run().status, lab.last.mode) == ("blocked", "incremental")
    assert lab.last.reasons == ["rows_drop_pct>50"]


def test_check_only_and_full(lab: Lab) -> None:
    lab.poll(121)
    before = lab.sql("SELECT count(*) FROM per_5m")
    assert (lab.run(check_only=True).status, lab.last.mode) == ("passed", "incremental")
    assert lab.sql("SELECT count(*) FROM per_5m") == before
    assert (lab.run(full=True).status, lab.last.why_full) == ("published", "asked for with --full")
    assert lab.run().status == "unchanged"


def test_verify_compares_with_a_full_build(lab: Lab) -> None:
    lab.poll(121)
    lab.run()
    lab.poll(122)  # not published yet, so it is not a difference
    assert lab.run(verify=True).status == "verified"
    lab.sql("UPDATE per_5m SET readings = 0 WHERE station < 3 AND bucket_ms = " + str(T0))
    assert lab.run(verify=True).status == "differs"
    assert lab.last.metrics == {"rows_missing": 3.0, "rows_extra": 3.0}
    lab.model(SQL.replace("max(bikes)", "min(bikes)"))
    assert "publish it first" in lab.run(verify=True).reasons[0]


def test_new_source_columns_are_checked_by_a_full_build(lab: Lab) -> None:
    star = SQL.replace("max(bikes) AS bikes", "max(struct_pack(bikes)) AS bikes")
    lab.model(star, accept=["columns_retyped"])
    lab.run()
    lab.write("ALTER TABLE raw ALTER bikes TYPE BIGINT")
    lab.poll(121)
    assert (lab.run().status, lab.last.mode) == ("published", "full")
    assert lab.last.why_full == "the result's columns changed"


# -- Which queries are safe -----------------------------------------------------------------

WINDOW = "CAST(floor(at_ms / 300000) AS BIGINT) * 300000"


def shape(tmp_path: Path, query: str, **spec: Any) -> Any:
    text = f"CREATE OR REPLACE TABLE lab.s.t AS {query}"
    (tmp_path / "m.sql").write_text(text, encoding="utf-8")
    incremental = {**INCREMENTAL, "source": "lab.s.raw", **spec}
    model = ModelSpec.model_validate(
        {"sql": "m.sql", "key": ["bucket_ms"], "incremental": incremental}
    )
    return parse_model(model, tmp_path, "spark")


@pytest.mark.parametrize(
    "query",
    [
        f"SELECT {WINDOW} AS bucket_ms, count(*) AS n FROM lab.s.raw GROUP BY {WINDOW}",
        f"SELECT {WINDOW} AS bucket_ms, count(*) AS n FROM lab.s.raw GROUP BY 1",
        f"SELECT {WINDOW} AS bucket_ms, count(*) AS n FROM lab.s.raw GROUP BY bucket_ms",
        "SELECT floor(at_ms / 300000) * 300000 AS bucket_ms, k FROM `lab`.`s`.`raw` WHERE k > 0",
        f"SELECT DISTINCT {WINDOW.replace('at_ms', 'r.at_ms')} AS bucket_ms, k FROM lab.s.raw AS r",
        f"WITH a AS (SELECT {WINDOW} AS w, explode(items) AS i FROM lab.s.raw) "
        "SELECT w AS bucket_ms, i.kind, sum(i.n) AS n FROM a GROUP BY w, i.kind",
        f"SELECT * FROM (SELECT {WINDOW} AS bucket_ms, k FROM lab.s.raw) x",
        f"SELECT bucket_ms, k, row_number() OVER (PARTITION BY bucket_ms ORDER BY k) AS rn "
        f"FROM (SELECT {WINDOW} AS bucket_ms, k FROM lab.s.raw) x",
        f"SELECT {WINDOW} AS bucket_ms, i FROM lab.s.raw LATERAL VIEW explode(items) e AS i",
    ],
)
def test_queries_that_keep_windows_apart_are_accepted(tmp_path: Path, query: str) -> None:
    model = shape(tmp_path, query)
    read = model.source.read("7", [Range(0, 300_000)])
    assert " VERSION AS OF 7 WHERE ((`at_ms` >= 0 AND `at_ms` < 300000)))" in read
    assert " VERSION AS OF 7)" in model.source.read("7", None)


GROUPED = f"SELECT {WINDOW} AS bucket_ms, count(*) AS n FROM lab.s.raw GROUP BY {WINDOW}"


@pytest.mark.parametrize(
    ("query", "why"),
    [
        (GROUPED.replace("300000", "600000"), "without the 5m window"),
        (f"SELECT {WINDOW} + 1 AS bucket_ms FROM lab.s.raw", "no column bucket_ms"),
        ("SELECT (at_ms DIV 300000) * 300000 AS bucket_ms FROM lab.s.raw", "no column bucket_ms"),
        ("SELECT at_ms AS bucket_ms FROM lab.s.raw", "no column bucket_ms"),
        (f"SELECT max({WINDOW}) AS bucket_ms, k FROM lab.s.raw GROUP BY k", "without the 5m"),
        (f"SELECT max({WINDOW}) AS bucket_ms FROM lab.s.raw", "combines all windows"),
        (f"{GROUPED} LIMIT 10", "LIMIT can reach"),
        (f"{GROUPED} UNION ALL {GROUPED}", "UNION"),
        (f"{GROUPED} WITH ROLLUP", "ROLLUP"),
        (
            f"SELECT {WINDOW} AS bucket_ms, lag(n) OVER (ORDER BY at_ms) AS p FROM lab.s.raw",
            "looks across windows",
        ),
        (f"SELECT {WINDOW} AS bucket_ms, d.x FROM lab.s.raw JOIN lab.s.d USING (k)", "JOINS"),
        (f"SELECT {WINDOW} AS bucket_ms, (SELECT 1) AS x FROM lab.s.raw", "inside an expression"),
        (GROUPED.replace("lab.s.raw", "lab.s.other"), "changes would go unnoticed"),
        (GROUPED.replace("lab.s.raw", "lab.s.raw VERSION AS OF 3"), "must be read whole"),
        (GROUPED.replace("lab.s.raw", "lab.s.raw TABLESAMPLE (5 PERCENT)"), "must be read whole"),
        (f"SELECT {WINDOW} AS bucket_ms, now() AS built FROM lab.s.raw", "from run to run"),
        (f"SELECT {WINDOW} AS bucket_ms, unix_timestamp() AS b FROM lab.s.raw", "from run to run"),
        (f"SELECT {WINDOW} AS bucket_ms, rand(1) AS r FROM lab.s.raw", "from run to run"),
        (f"SELECT {WINDOW} AS bucket_ms, lab.s.raw.k FROM lab.s.raw", "without the table's full"),
        (
            # e.bucket_ms is a field of the exploded struct, not the window.
            f"SELECT e.bucket_ms FROM (SELECT {WINDOW} AS bucket_ms, explode(i) AS e "
            "FROM lab.s.raw) x",
            "no column bucket_ms",
        ),
        (
            f"SELECT * EXCEPT (bucket_ms), 0 AS bucket_ms FROM (SELECT {WINDOW} AS bucket_ms "
            "FROM lab.s.raw) x",
            "EXCEPT",
        ),
        (
            f"WITH a AS (SELECT {WINDOW} AS bucket_ms, k FROM lab.s.raw) "
            "SELECT bucket_ms, k FROM a WHERE k IN (SELECT max(k) FROM a)",
            "inside an expression",
        ),
        (
            f"WITH a AS (SELECT DISTINCT k, at_ms FROM lab.s.raw) SELECT {WINDOW} AS bucket_ms "
            "FROM a",
            "DISTINCT without",
        ),
    ],
)
def test_queries_that_could_mix_windows_are_refused(tmp_path: Path, query: str, why: str) -> None:
    with pytest.raises(FatalError, match=r"m\.sql cannot be incremental: ") as refused:
        shape(tmp_path, query)
    assert why in str(refused.value)


def test_a_source_column_with_the_windows_name_is_refused(lab: Lab) -> None:
    lab.write("ALTER TABLE raw ADD COLUMN bucket_ms BIGINT")
    lab.model(SQL.rsplit("CAST", 1)[0] + "bucket_ms")
    assert lab.run().status == "failed"
    assert "raw has its own column bucket_ms" in lab.last.reasons[0]


def test_time_must_be_epoch_milliseconds(tmp_path: Path) -> None:
    lab = Lab(tmp_path)
    lab.write("ALTER TABLE raw ALTER at_ms TYPE DOUBLE")
    assert "at_ms is double" in lab.run().reasons[0]


def test_spec_mistakes_are_named(tmp_path: Path) -> None:
    entry = {"sql": "m.sql", "key": ["station"], "incremental": INCREMENTAL}
    with pytest.raises(ValidationError, match="needs a key that includes bucket_ms"):
        ModelSpec.model_validate(entry)
    with pytest.raises(ValidationError, match="such as 5m"):
        bad = {**INCREMENTAL, "window": "5 minutes"}
        ModelSpec.model_validate({**entry, "key": ["bucket_ms"], "incremental": bad})
    lab = Lab(tmp_path)
    body = json.loads(lab.spec.read_text(encoding="utf-8"))
    body["engine"] = {"type": "duckdb", "database": "x"}
    lab.spec.write_text(json.dumps(body), encoding="utf-8")
    with pytest.raises(FatalError, match="incremental models need Iceberg tables"):
        load_spec(lab.spec)
    cli = CliRunner()
    assert cli.invoke(app, ["publish", str(lab.spec), "--verify", "--full"]).exit_code == 2


def test_windows_join_and_history_is_followed() -> None:
    assert join_windows([10, 0, 5, 20, 20], 5) == (Range(0, 15), Range(20, 25))
    log = [Snapshot("2", "1", "append"), Snapshot("3", "2", "replace"), Snapshot("9", "2", "x")]
    assert operations_since(log, "1", "3", need_start=False) == ["replace", "append"]
    assert operations_since(log, "1", "3", need_start=True) is None  # expired
    assert operations_since(log, "9", "3", need_start=True) is None  # rolled back


class FakeReader:
    """The DataFrame calls behind SparkWriter.appended_windows."""

    def __init__(self) -> None:
        self.calls: list[Any] = []
        self.read = self

    def __getattr__(self, name: str) -> Any:
        def call(*args: str) -> Any:
            self.calls.append((name, *args))
            return [(300_000,), (None,)] if name == "collect" else self

        return call


def test_spark_reads_only_the_appended_rows() -> None:
    spark = FakeReader()
    windows = SparkWriter(None, spark).appended_windows("lab.s.raw", "1", "2", "at_ms", 300_000)
    assert windows == [300_000, None]
    assert ("option", "start-snapshot-id", "1") in spark.calls
    assert ("option", "end-snapshot-id", "2") in spark.calls
    assert ("load", "lab.s.raw") in spark.calls


class FakeSession:
    def __init__(self) -> None:
        self.ran: list[str] = []

    def sql(self, statement: str) -> Any:
        self.ran.append(statement)
        return self

    def collect(self) -> list[tuple[int]]:
        return []


def test_spark_keeps_the_compared_rows_only_until_they_are_released() -> None:
    spark = FakeSession()
    writer = SparkWriter(None, spark)
    writer.hold("x", "SELECT 1")
    writer.release()
    writer.release()
    assert spark.ran == [
        "CACHE TABLE x OPTIONS ('storageLevel' 'MEMORY_AND_DISK') AS SELECT 1",
        "UNCACHE TABLE IF EXISTS x",
        "DROP VIEW IF EXISTS x",
    ]
