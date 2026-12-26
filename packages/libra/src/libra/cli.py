"""libra CLI. The report goes to stdout. Exit 0 ok, 1 a --fail-on condition held, 2 tool error."""

from __future__ import annotations

import json
from enum import StrEnum
from pathlib import Path
from typing import Annotated

import typer

from arsenal_core.errors import ArsenalError, FatalError
from arsenal_core.fons import DATABASE_KINDS, FONS_BINARY_KINDS
from arsenal_core.version import version_callback
from libra import __version__
from libra.attribution import attribute
from libra.compare import Builder, Query, run
from libra.contract import load as load_contract
from libra.contract import score
from libra.engines import DEFAULT_TIMEOUT_SECONDS, connect
from libra.html import render as render_html
from libra.publish import load_spec
from libra.publish import publish as publish_models
from libra.publish import render as render_publish
from libra.report import failed, parse_conditions, to_json, to_markdown, to_text
from libra.sources import clean, load_pair

app = typer.Typer(
    help="Libra — compare what old and new SQL produce, inside the warehouse, in aggregate.",
    no_args_is_help=True,
)

EXIT_FAILURES = 1
EXIT_TOOL_ERROR = 2


class Engine(StrEnum):
    duckdb = "duckdb"
    sqlite = "sqlite"
    databricks = "databricks"
    snowflake = "snowflake"


class Format(StrEnum):
    text = "text"
    json = "json"
    markdown = "markdown"


@app.callback()
def main(
    version: bool = typer.Option(
        False,
        "--version",
        callback=version_callback("de-libra", __version__),
        is_eager=True,
        help="Print the version and exit.",
    ),
) -> None:
    """Libra — compare what old and new SQL produce, inside the warehouse, in aggregate."""
    del version


@app.command()
def diff(
    sql: Annotated[
        Path | None, typer.Argument(help="SQL file to compare with its --git version.")
    ] = None,
    git: Annotated[
        str | None, typer.Option("--git", help="Compare SQL with its version at this ref.")
    ] = None,
    before: Annotated[Path | None, typer.Option("--before", help="Old SQL file.")] = None,
    after: Annotated[Path | None, typer.Option("--after", help="New SQL file.")] = None,
    key: Annotated[
        list[str] | None,
        typer.Option("--key", help="Column that identifies a row. Repeat for a composite key."),
    ] = None,
    engine: Annotated[Engine, typer.Option("--engine", help="Where to run both queries.")] = (
        Engine.duckdb
    ),
    database: Annotated[
        str | None, typer.Option("--database", help="DuckDB or SQLite database file (read-only).")
    ] = None,
    source: Annotated[
        str | None,
        typer.Option(
            "--source",
            help=(
                "A fons source to run both queries against, in place of --engine and --database: "
                + ", ".join(DATABASE_KINDS + FONS_BINARY_KINDS)
                + "."
            ),
        ),
    ] = None,
    where: Annotated[
        str | None,
        typer.Option("--where", help="Condition applied to both results, to limit cost."),
    ] = None,
    fail_on: Annotated[
        list[str] | None,
        typer.Option("--fail-on", help="Exit 1 when this holds, e.g. 'dup_keys>0'. Repeatable."),
    ] = None,
    output: Annotated[Format, typer.Option("--format", help="Report format.")] = Format.text,
    arche: Annotated[
        Path | None,
        typer.Option(
            "--arche", help="arche run folder (changes.json, columns.json) for the change."
        ),
    ] = None,
    arche_base: Annotated[
        Path | None,
        typer.Option("--arche-base", help="arche run folder for the old commit, for exact links."),
    ] = None,
    contract: Annotated[
        Path | None,
        typer.Option("--contract", help="Contract YAML to score both results against."),
    ] = None,
    html: Annotated[
        Path | None, typer.Option("--html", help="Also write an offline HTML report here.")
    ] = None,
    notes: Annotated[
        Path | None,
        typer.Option("--notes", help="Text file shown in the HTML report as unmeasured notes."),
    ] = None,
    timeout: Annotated[
        int, typer.Option("--timeout", help="Seconds a warehouse query may run.")
    ] = DEFAULT_TIMEOUT_SECONDS,
) -> None:
    """Run the old and new SQL in the warehouse and report how the results differ.

    Only counts, totals and numeric ranges come back; rows stay in the warehouse.
    """
    try:
        if arche_base is not None and arche is None:
            raise FatalError("--arche-base needs --arche")
        if notes is not None and html is None:
            raise FatalError("--notes needs --html")
        conditions = parse_conditions(fail_on or [])
        pair = load_pair(sql, before, after, git)
        rules = load_contract(contract) if contract is not None else None
        warehouse = connect(engine.value, database, timeout, source)
        try:
            scope = _where(where, warehouse.dialect)
            old = Query(clean(pair.before, pair.before_label, warehouse.dialect), scope)
            new = Query(clean(pair.after, pair.after_label, warehouse.dialect), scope)
            labels = (pair.before_label, pair.after_label)
            report = run(warehouse, old, new, key or [], labels)
            if rules is not None:
                builder = Builder(warehouse.dialect, old, new)
                before_cols, after_cols = (
                    report.columns(report.before),
                    report.columns(report.after),
                )
                report.contract = score(warehouse, builder, rules, before_cols, after_cols)
        finally:
            warehouse.close()
        if arche is not None:
            report.likely_causes = attribute(report, arche, arche_base, sql or after)
        failures = failed(report, conditions)
        if html is not None:
            _write_html(html, render_html(report, failures, _notes(notes)))
    except ArsenalError as e:
        typer.echo(f"libra: {e}", err=True)
        raise typer.Exit(EXIT_TOOL_ERROR) from e
    render = {Format.text: to_text, Format.json: to_json, Format.markdown: to_markdown}[output]
    typer.echo(render(report, failures))
    if failures:
        raise typer.Exit(EXIT_FAILURES)


class PublishFormat(StrEnum):
    text = "text"
    json = "json"


@app.command()
def publish(
    spec: Annotated[Path, typer.Argument(help="YAML file listing the models, in build order.")],
    model: Annotated[
        list[str] | None,
        typer.Option("--model", help="Only this model: its table or SQL file. Repeatable."),
    ] = None,
    accept: Annotated[
        list[str] | None,
        typer.Option(
            "--accept",
            help="Let this metric pass for this run, e.g. columns_removed. Repeatable.",
        ),
    ] = None,
    check_only: Annotated[
        bool, typer.Option("--check-only", help="Build and check, but publish nothing.")
    ] = False,
    full: Annotated[
        bool,
        typer.Option("--full", help="Rebuild every model, all of it."),
    ] = False,
    verify: Annotated[
        bool,
        typer.Option(
            "--verify",
            help="Publish nothing; compare incremental models with a full build.",
        ),
    ] = False,
    jobs: Annotated[
        int | None,
        typer.Option("--jobs", min=1, max=16, help="Models to publish at once (Spark only)."),
    ] = None,
    output: Annotated[
        PublishFormat, typer.Option("--format", help="Report format.")
    ] = PublishFormat.text,
) -> None:
    """Build each model beside its table, check it, and replace the table only if it passes.

    Exit 0 when every model was published, 1 when one was blocked or --verify found a
    difference, 2 when one failed to run.
    """
    if verify and (full or check_only or accept):
        typer.echo(
            "libra: --verify cannot be combined with --full, --check-only or --accept", err=True
        )
        raise typer.Exit(EXIT_TOOL_ERROR)
    try:
        outcomes = publish_models(
            load_spec(spec),
            spec.resolve().parent,
            only=model or [],
            accept=accept or [],
            check_only=check_only,
            full=full,
            verify=verify,
            jobs=jobs,
        )
    except ArsenalError as e:
        typer.echo(f"libra: {e}", err=True)
        raise typer.Exit(EXIT_TOOL_ERROR) from e
    if output is PublishFormat.json:
        typer.echo(json.dumps([o.row() for o in outcomes], ensure_ascii=False, indent=2))
    else:
        typer.echo(render_publish(outcomes))
    statuses = {o.status for o in outcomes}
    if "failed" in statuses:
        raise typer.Exit(EXIT_TOOL_ERROR)
    if statuses & {"blocked", "differs"}:
        raise typer.Exit(EXIT_FAILURES)


def _where(condition: str | None, dialect: str) -> str | None:
    if condition is None:
        return None
    try:
        clean(f"SELECT 1 WHERE {condition}", "--where", dialect)
    except FatalError as e:
        raise FatalError(f"--where is not a valid condition: {e}") from e
    return condition


def _notes(path: Path | None) -> str | None:
    if path is None:
        return None
    try:
        return path.read_text(encoding="utf-8")
    except OSError as e:
        raise FatalError(f"cannot read {path}: {e.strerror or e}") from e


def _write_html(path: Path, page: str) -> None:
    try:
        path.write_text(page, encoding="utf-8")
    except OSError as e:
        raise FatalError(f"cannot write {path}: {e.strerror or e}") from e
