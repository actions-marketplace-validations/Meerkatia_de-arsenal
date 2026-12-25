"""libra publish: a model replaces its table only when its result passes."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

import duckdb
import pytest
from typer.testing import CliRunner

from arsenal_core.errors import FatalError
from libra.cli import app
from libra.publish import ModelSpec, load_spec, parse_model, publish
from libra.writers import DuckDBWriter, SparkWriter

DAILY = """-- Orders per day; the comment and spacing must survive.
CREATE OR REPLACE TABLE daily AS
SELECT day, count(*) AS orders, max(json_extract_string(payload, '$.coupon')) AS coupon
FROM raw GROUP BY day;
"""
BUSY = "CREATE OR REPLACE TABLE busy AS SELECT day FROM daily WHERE orders > 1"
OTHER = "CREATE OR REPLACE TABLE other AS SELECT count(*) AS n FROM raw"


class Project:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.db = root / "w.duckdb"
        self.spec = root / "models.yaml"

    def sql(self, statement: str) -> list[tuple[Any, ...]]:
        with duckdb.connect(str(self.db)) as con:
            return con.execute(statement).fetchall()

    def raw(self, start: int, days: int, payload: str) -> None:
        self.sql(
            f"INSERT INTO raw SELECT DATE '2026-12-01' + CAST(i // 2 AS INTEGER), '{payload}' "
            f"FROM range({start * 2}, {(start + days) * 2}) t(i)"
        )

    def models(self, *models: dict[str, Any]) -> None:
        body = {
            "name": "shop",
            "state_dir": str(self.root / "state"),
            "engine": {"type": "duckdb", "database": str(self.db)},
            "models": list(models),
        }
        self.spec.write_text(json.dumps(body), encoding="utf-8")

    def run(self, **options: Any) -> list[tuple[str, str]]:
        self.last = publish(load_spec(self.spec), self.root, **options)
        return [(o.table, o.status) for o in self.last]

    def tables(self) -> set[str]:
        return {str(r[0]) for r in self.sql("SELECT table_name FROM duckdb_tables()")}


@pytest.fixture
def shop(tmp_path: Path) -> Project:
    project = Project(tmp_path)
    project.sql("CREATE TABLE raw (day DATE, payload VARCHAR)")
    project.raw(0, 10, '{"coupon": "A"}')
    for name, text in {"daily": DAILY, "busy": BUSY, "other": OTHER}.items():
        (tmp_path / f"{name}.sql").write_text(text, encoding="utf-8")
    project.models(
        {"sql": "daily.sql", "key": ["day"]},
        {"sql": "busy.sql", "key": ["day"]},
        {"sql": "other.sql"},
    )
    return project


ALL_PUBLISHED = [("daily", "published"), ("busy", "published"), ("other", "published")]


def edit(shop: Project, name: str, old: str, new: str) -> None:
    path = shop.root / f"{name}.sql"
    text = path.read_text(encoding="utf-8")
    assert old in text
    path.write_text(text.replace(old, new), encoding="utf-8")


def test_a_first_build_then_a_rebuild_publish_and_leave_no_audit_table(shop: Project) -> None:
    assert shop.run() == ALL_PUBLISHED
    assert all(o.first_build for o in shop.last)
    shop.raw(10, 5, '{"coupon": "B"}')
    assert shop.run() == ALL_PUBLISHED
    assert not any(o.first_build for o in shop.last)
    assert shop.sql("SELECT count(*), count(coupon) FROM daily") == [(15, 15)]
    assert shop.tables() == {"raw", "daily", "busy", "other"}


@pytest.mark.parametrize(
    ("old", "new", "reason"),
    [
        ("$.coupon", "$.cupon", "columns_emptied>0: coupon"),
        ("FROM raw", "FROM raw WHERE day > '2030-01-01'", "rows_after==0"),
        ("FROM raw", "FROM raw WHERE day < '2026-12-04'", "rows_drop_pct>50"),
        ("GROUP BY day", "GROUP BY day UNION ALL SELECT day, 1, 'A' FROM raw", "dup_keys>0"),
        ("count(*) AS orders", "count(*)::VARCHAR AS orders", "columns_retyped>0"),
        (", max(json_extract_string(payload, '$.coupon')) AS coupon", "", "columns_removed>0"),
    ],
)
def test_a_bad_result_is_blocked_and_the_table_kept(
    shop: Project, old: str, new: str, reason: str
) -> None:
    shop.run()
    before = shop.sql("SELECT * FROM daily ORDER BY day")
    edit(shop, "daily", old, new)

    assert shop.run() == [("daily", "blocked"), ("busy", "skipped"), ("other", "published")]
    assert reason in shop.last[0].reasons
    assert shop.last[1].reasons == ["reads daily, which was not published"]
    assert shop.sql("SELECT * FROM daily ORDER BY day") == before
    assert shop.last[0].audit_table == "daily__libra_audit"
    assert "daily__libra_audit" in shop.tables()

    (shop.root / "daily.sql").write_text(DAILY, encoding="utf-8")
    assert shop.run() == ALL_PUBLISHED
    assert "daily__libra_audit" not in shop.tables()


def test_a_field_renamed_at_the_source_is_found_in_the_new_rows(shop: Project) -> None:
    """The rebuilt history still holds old values, so no column is NULL throughout."""

    shop.run()
    shop.raw(10, 5, '{"coupon_code": "B"}')
    assert shop.run()[0] == ("daily", "blocked")
    assert shop.last[0].reasons == ["columns_emptied>0: coupon (in all 5 new rows)"]


def test_a_column_that_is_often_null_needs_more_new_rows_to_count(shop: Project) -> None:
    shop.raw(10, 10, "{}")
    shop.run()  # half of the days have no coupon
    shop.raw(20, 5, "{}")
    assert shop.run() == ALL_PUBLISHED
    shop.raw(25, 20, "{}")
    assert shop.run()[0] == ("daily", "blocked")


def test_a_first_build_blocks_an_empty_column_and_makes_no_table(shop: Project) -> None:
    edit(shop, "daily", "$.coupon", "$.cupon")
    assert shop.run()[0] == ("daily", "blocked")
    assert "daily" not in shop.tables()


def test_sql_that_does_not_run_fails_without_touching_the_table(shop: Project) -> None:
    shop.run()
    before = shop.sql("SELECT * FROM daily ORDER BY day")
    edit(shop, "daily", "count(*) AS orders", "count(nope) AS orders")
    assert shop.run() == [("daily", "failed"), ("busy", "skipped"), ("other", "published")]
    assert "nope" in shop.last[0].reasons[0]
    assert shop.sql("SELECT * FROM daily ORDER BY day") == before
    assert "daily__libra_audit" not in shop.tables()


def test_accept_lets_an_intended_change_through(shop: Project) -> None:
    shop.run()
    edit(shop, "daily", ", max(json_extract_string(payload, '$.coupon')) AS coupon", "")
    assert shop.run(accept=["columns_removed"]) == ALL_PUBLISHED
    with pytest.raises(FatalError, match="accept names colums"):
        shop.run(accept=["colums"])


def test_block_on_replaces_the_default_for_its_metric(shop: Project) -> None:
    daily = {"sql": "daily.sql", "key": ["day"], "block_on": ["rows_drop_pct>10", "changed_rows>0"]}
    shop.models(daily)
    shop.run()
    shop.sql("DELETE FROM raw WHERE day >= '2026-12-09'")
    shop.run()
    assert shop.last[0].reasons == ["rows_drop_pct>10"]
    shop.models({**daily, "block_on": ["rows_dorp>1"]})
    assert shop.run() == [("daily", "failed")]
    assert "block_on refers to rows_dorp" in shop.last[0].reasons[0]


def test_a_contract_blocks_when_a_rule_fails(shop: Project) -> None:
    (shop.root / "c.yaml").write_text(
        "name: c\ncolumns:\n  - {name: orders, type: numeric, min: 1, max: 2}\n", encoding="utf-8"
    )
    shop.models({"sql": "daily.sql", "key": ["day"], "contract": "c.yaml"})
    assert shop.run() == [("daily", "published")]
    shop.raw(0, 1, '{"coupon": "A"}')
    assert shop.run() == [("daily", "blocked")]
    assert shop.last[0].reasons == ["contract_failing>0"]


def test_check_only_publishes_nothing(shop: Project) -> None:
    shop.models({"sql": "daily.sql", "key": ["day"]})
    assert shop.run(check_only=True) == [("daily", "passed")]
    assert shop.tables() == {"raw"}


class RacingWriter(DuckDBWriter):
    """Reports a new version each time, as if another job kept writing the table."""

    calls = 0

    def snapshot(self, table: str) -> str | None:
        self.calls += 1
        return str(self.calls)


def test_a_table_written_during_the_check_is_not_overwritten(shop: Project) -> None:
    shop.models({"sql": "daily.sql", "key": ["day"]})
    shop.run()
    shop.run(writer=RacingWriter(str(shop.db)))
    assert shop.last[0].status == "failed"
    assert "written by someone else" in shop.last[0].reasons[0]


def test_only_one_run_at_a_time_and_every_run_is_recorded(
    shop: Project, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("libra.publish.LOCK_WAIT_SECONDS", 0.1)
    shop.run()
    state = shop.root / "state"
    lock = sqlite3.connect(state / "shop.libra.lock", isolation_level=None)
    lock.execute("BEGIN EXCLUSIVE")
    with pytest.raises(FatalError, match="another libra publish of 'shop' is still running"):
        shop.run()
    lock.close()
    with sqlite3.connect(state / "shop.libra.db") as db:
        rows = db.execute("SELECT table_name, status, detail FROM publications").fetchall()
    assert [(t, s) for t, s, _ in rows] == ALL_PUBLISHED
    assert json.loads(rows[0][2])["metrics"]["rows_after"] == 10


@pytest.mark.parametrize(
    "text",
    [
        "SELECT 1",
        "CREATE TABLE t AS SELECT 1",
        "CREATE OR REPLACE VIEW t AS SELECT 1",
        "CREATE OR REPLACE TABLE t (a INT)",
        "CREATE OR REPLACE TABLE t AS SELECT 1; DROP TABLE raw",
        "CREATE OR REPLACE TABLE t LOCATION 's3://b/t' AS SELECT 1",
        "CREATE OR REPLACE TABLE t AS SELECT {{ x }}",
    ],
)
def test_files_that_are_not_one_replaceable_table_are_refused(tmp_path: Path, text: str) -> None:
    (tmp_path / "m.sql").write_text(text, encoding="utf-8")
    with pytest.raises(FatalError, match=r"m\.sql"):
        parse_model(ModelSpec(sql="m.sql"), tmp_path, "spark")


def test_spark_sql_is_run_as_written(tmp_path: Path) -> None:
    """sqlglot would rewrite get_json_object and drop the hint; only the table name changes."""

    query = "WITH t AS (SELECT /*+ COALESCE(1) */ get_json_object(p, '$.a') AS a FROM lab.s.raw)\n"
    query += "SELECT a, '(' AS paren FROM t -- AS SELECT"
    options = " USING iceberg PARTITIONED BY (bucket(4, a)) TBLPROPERTIES ('k' = 'v AS') AS\n"
    head = "-- why\nCREATE OR REPLACE TABLE lab.`my s`.x"
    (tmp_path / "m.sql").write_text(f"{head}{options}{query}\n;\n", encoding="utf-8")

    model = parse_model(ModelSpec(sql="m.sql"), tmp_path, "spark")

    assert model.name == "lab.my s.x"
    assert model.build_audit() == (
        f"CREATE OR REPLACE TABLE lab.`my s`.`x__libra_audit`{options}"
        "WITH t AS (SELECT /*+ COALESCE(1) */ get_json_object(p, '$.a') AS a FROM lab.s.raw)\n"
        "SELECT a, '(' AS paren FROM t"
    )
    assert model.publish() == (
        f"CREATE OR REPLACE TABLE lab.`my s`.x{options}SELECT * FROM lab.`my s`.`x__libra_audit`"
    )
    assert "lab.s.raw" in model.reads


def test_cli_exit_codes_and_formats(shop: Project) -> None:
    cli = CliRunner()
    done = cli.invoke(app, ["publish", str(shop.spec)])
    assert done.exit_code == 0 and "PUBLISHED  daily  rows new -> 10" in done.output

    edit(shop, "daily", "$.coupon", "$.cupon")
    blocked = cli.invoke(app, ["publish", str(shop.spec)])
    assert blocked.exit_code == 1
    assert "daily was not changed; the new result is in daily__libra_audit" in blocked.output

    asked = ["publish", str(shop.spec), "--model", "other", "--format", "json"]
    [other] = json.loads(cli.invoke(app, asked).stdout)
    assert (other["table"], other["status"]) == ("other", "published")

    edit(shop, "daily", "count(*)", "count(nope)")
    assert cli.invoke(app, ["publish", str(shop.spec)]).exit_code == 2
    assert cli.invoke(app, ["publish", str(shop.spec), "--model", "x"]).exit_code == 2


class FakeSpark:
    """The few Spark Connect calls SparkWriter makes."""

    def __init__(self, refuse: str = "") -> None:
        self.refuse = refuse
        self.ran: list[str] = []
        self.catalog = self

    def tableExists(self, table: str) -> bool:
        return table == "lab.s.x"

    def sql(self, statement: str) -> Any:
        self.ran.append(statement)
        if self.refuse and self.refuse in statement:
            raise RuntimeError("[NOT_SUPPORTED] no\nstack trace")
        return self

    def collect(self) -> list[tuple[int]]:
        return [(42,)]


def test_spark_writer_reads_snapshots_and_drops_files() -> None:
    spark = FakeSpark()
    writer = SparkWriter(None, spark)
    assert writer.exists("lab.s.x") and not writer.exists("lab.s.y")
    assert writer.snapshot("lab.s.x") == "42"
    writer.drop("lab.s.y")
    assert spark.ran[-1] == "DROP TABLE IF EXISTS lab.s.y PURGE"

    spark = FakeSpark(refuse="PURGE")
    SparkWriter(None, spark).drop("lab.s.y")
    assert spark.ran[-1] == "DROP TABLE IF EXISTS lab.s.y"
    assert SparkWriter(None, FakeSpark(refuse="refs")).snapshot("lab.s.x") is None
    with pytest.raises(FatalError, match=r"^warehouse error: \[NOT_SUPPORTED\] no$"):
        SparkWriter(None, FakeSpark(refuse="SELECT")).execute("SELECT 1")


def test_spark_needs_an_address(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SPARK_REMOTE", raising=False)
    with pytest.raises(FatalError, match=r"engine\.remote or SPARK_REMOTE"):
        SparkWriter(None)
