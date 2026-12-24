"""libra --source with fons snowflake, spark and iceberg sources: queries go through `fons pull`.

A fake fons (a Python script, run with this interpreter so it works on Windows too) stands in
for the real binary: it runs the SQL in DuckDB against a small warehouse and writes the
Parquet file fons would write.
"""

import sys
from pathlib import Path

import pytest
from _warehouse import OLD, build
from typer.testing import CliRunner

from arsenal_core.errors import FatalError
from libra import engines
from libra.cli import app
from libra.engines import FonsCliEngine, connect

runner = CliRunner()

FAKE_FONS = """import sys, duckdb
args = sys.argv[1:]
log = open({log!r}, "a")
log.write(" ".join(args[:3]) + "\\n")
if args[0] != "pull":
    sys.exit(2)
if args[1] == "--on" and args[2] == "broken":
    sys.stderr.write("fons: broken: cannot connect: 390186 (08004): role not granted\\n")
    sys.exit(1)
sql = args[3] if args[1] == "--on" else args[1]
out = args[args.index("-o") + 1]
if "INSERT" in sql.upper():
    sys.stderr.write("fons: only one read-only statement is allowed\\n")
    sys.exit(2)
db = duckdb.connect({warehouse!r}, read_only=True)
db.execute(f"COPY ({{sql}}) TO '{{out}}' (FORMAT parquet)")
"""


@pytest.fixture
def fons_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    home = tmp_path / "fons"
    home.mkdir()
    monkeypatch.setenv("FONS_HOME", str(home))
    monkeypatch.chdir(tmp_path)
    return home


@pytest.fixture
def fake_fons(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    log = tmp_path / "fons.log"
    script = tmp_path / "fake_fons.py"
    script.write_text(
        FAKE_FONS.format(log=str(log), warehouse=build(tmp_path / "w.duckdb")), encoding="utf-8"
    )
    monkeypatch.setattr(engines, "_fons_command", lambda: [sys.executable, str(script)])
    return log


def register(home: Path, sources: str) -> None:
    (home / "sources.yaml").write_text(f"version: 1\nsources:\n{sources}", encoding="utf-8")


SF = "  sf: {kind: snowflake, url: 'snowflake://me:${SF_PW}@acct/db/s?warehouse=WH'}\n"
DBX = "  dbx: {kind: spark, url: 'spark://dbc-1.cloud.databricks.com:443/default?token=${T}'}\n"


def test_snowflake_and_spark_sources_run_through_fons(fons_home: Path, fake_fons: Path) -> None:
    register(fons_home, SF + DBX)
    for name, dialect, label in (("sf", "snowflake", "snowflake"), ("dbx", "databricks", "spark")):
        engine = connect("duckdb", None, 30, name)
        try:
            assert isinstance(engine, FonsCliEngine)
            assert engine.dialect == dialect
            assert engine.label == label  # the report says spark, not the dialect's name
            assert engine.rows("SELECT count(*), sum(amount) FROM orders") == [
                (100, pytest.approx(50500))
            ]
            types = {c.name: c.type for c in engine.columns(OLD)}
            assert types["order_id"] == "BIGINT"
            assert types["amount"].startswith("DECIMAL")
            assert types["status"] == "VARCHAR"
        finally:
            engine.close()
    assert "pull --on sf" in fake_fons.read_text()


def test_iceberg_source_runs_in_fons_without_on(fons_home: Path, fake_fons: Path) -> None:
    """An Iceberg catalog is local to fons: `fons pull <sql>`, DuckDB dialect."""
    register(
        fons_home,
        "  lab: {kind: iceberg, url: 'iceberg+http://localhost:8181?warehouse=lab"
        "&data=s3://warehouse/', policy: {mask: [status]}}\n",
    )
    engine = connect("duckdb", None, 30, "lab")
    try:
        assert isinstance(engine, FonsCliEngine)
        assert engine.dialect == "duckdb"
        assert engine.label == "duckdb (iceberg)"
        assert engine.verified is True  # R2 Data Catalog, 2026-12-24
        assert engine.rows("SELECT count(*) FROM orders") == [(100,)]
    finally:
        engine.close()
    assert fake_fons.read_text().splitlines()[-1].startswith("pull SELECT count(*)")


def test_libra_diff_through_fons(fons_home: Path, fake_fons: Path, tmp_path: Path) -> None:
    register(fons_home, SF)
    (tmp_path / "old.sql").write_text(OLD)
    (tmp_path / "new.sql").write_text(OLD + " WHERE amount > 100")
    result = runner.invoke(
        app,
        [
            "diff",
            "--before",
            "old.sql",
            "--after",
            "new.sql",
            "--source",
            "sf",
            "--key",
            "order_id",
        ],
    )
    assert result.exit_code == 0, result.output
    assert "rows" in result.output


def test_policy_is_left_to_fons(fons_home: Path, fake_fons: Path) -> None:
    """fons applies a snowflake or spark source's policy itself, so libra may read it."""
    register(
        fons_home,
        "  sf: {kind: snowflake, url: 'snowflake://me:${SF_PW}@acct/db/s',"
        " policy: {allow: [s.orders], mask: [status]}}\n",
    )
    engine = connect("duckdb", None, 30, "sf")
    engine.close()


def test_fons_errors_come_back_without_secrets(
    fons_home: Path, fake_fons: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    register(fons_home, "  broken: {kind: snowflake, url: 'snowflake://me:${SF_PW}@acct/db'}\n")
    monkeypatch.setenv("SF_PW", "hunter2-secret")
    engine = connect("duckdb", None, 30, "broken")
    with pytest.raises(FatalError, match="role not granted") as caught:
        engine.rows("SELECT 1")
    assert "hunter2-secret" not in str(caught.value)


def test_writes_are_refused_by_fons(fons_home: Path, fake_fons: Path) -> None:
    register(fons_home, SF)
    engine = connect("duckdb", None, 30, "sf")
    with pytest.raises(FatalError, match="read-only"):
        engine.rows("INSERT INTO orders VALUES (1)")


def test_missing_fons_binary(
    fons_home: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    register(fons_home, SF)
    monkeypatch.setenv("PATH", str(tmp_path / "empty"))
    with pytest.raises(FatalError, match="brew install"):
        connect("duckdb", None, 30, "sf")
