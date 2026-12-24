"""libra --source: run both queries against a source registered with fons."""

from pathlib import Path

import pytest
from _warehouse import OLD, build
from typer.testing import CliRunner

from arsenal_core.errors import FatalError
from libra.cli import app
from libra.engines import FonsEngine, connect

runner = CliRunner()
NEW = OLD + " WHERE amount > 0"


@pytest.fixture
def fons_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    home = tmp_path / "fons"
    home.mkdir()
    monkeypatch.setenv("FONS_HOME", str(home))
    monkeypatch.chdir(tmp_path)
    return home


def register(home: Path, sources: str) -> None:
    (home / "sources.yaml").write_text(f"version: 1\nsources:\n{sources}", encoding="utf-8")


def test_source_runs_against_a_fons_duckdb_file(fons_home: Path, tmp_path: Path) -> None:
    register(fons_home, f"  wh: {{kind: duckdb, url: '{build(tmp_path / 'w.duckdb')}'}}\n")
    (tmp_path / "old.sql").write_text(OLD)
    (tmp_path / "new.sql").write_text(NEW)
    result = runner.invoke(
        app,
        [
            "diff",
            "--before",
            "old.sql",
            "--after",
            "new.sql",
            "--source",
            "wh",
            "--key",
            "order_id",
        ],
    )
    assert result.exit_code == 0, result.output
    assert "rows" in result.output


def test_source_is_read_only(fons_home: Path, tmp_path: Path) -> None:
    register(fons_home, f"  wh: {{kind: duckdb, url: '{build(tmp_path / 'w.duckdb')}'}}\n")
    engine = connect("duckdb", None, 10, "wh")
    try:
        with pytest.raises(FatalError):
            engine.rows("CREATE TABLE nope (x INT)")
    finally:
        engine.close()


def test_source_alone(fons_home: Path) -> None:
    with pytest.raises(FatalError, match="--source replaces"):
        connect("duckdb", "x.duckdb", 10, "wh")


def test_files_source_is_refused(fons_home: Path) -> None:
    register(fons_home, "  sales: {kind: files, url: '/x/*.csv'}\n")
    with pytest.raises(FatalError, match="sales' is files"):
        FonsEngine("sales")


def test_connection_failure_hides_the_password(
    fons_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    register(
        fons_home, "  shop: {kind: postgres, url: 'postgres://app:${SHOP_PW}@127.0.0.1:1/shop'}\n"
    )
    monkeypatch.setenv("SHOP_PW", "hunter2-secret")
    with pytest.raises(FatalError) as caught:
        FonsEngine("shop")
    assert "hunter2-secret" not in str(caught.value)


def test_driver_message_with_the_dsn_is_redacted(
    fons_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import duckdb

    register(fons_home, "  shop: {kind: postgres, url: 'postgres://app:${SHOP_PW}@db/shop'}\n")
    monkeypatch.setenv("SHOP_PW", "hunter2-secret")

    class Echoing:
        """A connection whose ATTACH fails with the statement in the message, as drivers do."""

        def execute(self, sql: str) -> None:
            if sql.startswith("ATTACH"):
                raise duckdb.IOException(f"could not connect: {sql}")

        def close(self) -> None:
            pass

    def connect(*_: object, **__: object) -> Echoing:
        return Echoing()

    monkeypatch.setattr(duckdb, "connect", connect)
    with pytest.raises(FatalError, match="could not connect") as caught:
        FonsEngine("shop")
    assert "hunter2-secret" not in str(caught.value)


def test_source_help_names_every_kind_libra_runs() -> None:
    """`libra diff --help` once listed only the DuckDB-attached kinds.

    Reads the option's help from the command rather than the rendered output, which Rich
    colours (and splits with escape codes) on CI.
    """
    from typing import Any

    import typer.main

    from arsenal_core.fons import DATABASE_KINDS, PLUGIN_KINDS

    group: Any = typer.main.get_command(app)
    option: Any = next(p for p in group.commands["diff"].params if p.name == "source")
    for kind in DATABASE_KINDS + PLUGIN_KINDS:
        assert kind in option.help
