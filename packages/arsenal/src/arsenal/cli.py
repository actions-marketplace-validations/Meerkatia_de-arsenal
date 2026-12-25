"""Arsenal CLI — 단일 진입점. 위임만 하고 로직을 갖지 않는다.

구현: docs/plans/2026-07-08-m4-integration-release.md Task 4.0
"""

import contextlib
import glob
import importlib
import json
import os
import sys
from collections.abc import Generator, Iterator
from importlib import resources
from importlib.resources.abc import Traversable
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.csv as pa_csv
import typer

from arsenal import __version__, dataset, guide, stages, transforms
from arsenal.peek import peek_source, render_report
from arsenal.project import ArsenalProject, DbtProjectRef, DistributedRef, StreamRef, load_project
from arsenal_core.errors import ArsenalError, FatalError
from arsenal_core.security import load_overrides
from arsenal_core.spec import load_pipeline
from arsenal_core.version import installed_versions, version_callback
from gladius import engine as gladius_engine
from gladius.cli import app as gladius_app
from gladius.compile import compile_sql
from gladius.loader import load_transform
from pugio.cli import app as pugio_app
from pugio.runner import run_pipeline as _pugio_run_pipeline

# Exit codes shared by every DE Arsenal CLI: 0 ok, 1 the check found a problem, 2 the
# command could not run (bad spec, missing file, unreachable source).
EXIT_FAILURES = 1
EXIT_TOOL_ERROR = 2

app = typer.Typer(
    help="Data pipelines you can stop, rerun and review before they publish. "
    "Start with: init → run → query. Lost? Run `arsenal guide`."
)

# `arsenal --version` also lists whichever sibling distributions are installed.
_SIBLING_DISTRIBUTIONS = (
    "arsenal-core",
    "pugio",
    "de-gladius",
    "de-scorpio",
    "de-scutum",
    "spatha",
    "de-augur",
    "de-aquila",
    "de-ballista",
    "de-censor",
    "de-hasta",
    "de-libra",
    "de-onager",
    "de-pilum",
    "de-vigil",
)


def _sibling_versions() -> list[str]:
    return [f"  {line}" for line in installed_versions(_SIBLING_DISTRIBUTIONS)]


@app.callback()
def main(
    version: bool = typer.Option(
        False,
        "--version",
        callback=version_callback("de-arsenal", __version__, extra=_sibling_versions),
        is_eager=True,
        help="Print the version and exit.",
    ),
) -> None:
    del version


_RECIPES_DIRNAME = guide.RECIPES_DIRNAME


def _fatal(e: ArsenalError) -> typer.Exit:
    """Print `error: {e}` and return the tool-error exit. Use as `raise _fatal(e) from e`."""
    typer.echo(f"error: {e}", err=True)
    return typer.Exit(EXIT_TOOL_ERROR)


def _available_recipes() -> list[str]:
    return guide.available_recipes()


def _scaffold_recipe(recipe: str, dest: Path) -> None:
    """레시피 패키지 데이터를 dest로 복사. 기존 파일이 하나라도 있으면 통째로 거부."""
    available = _available_recipes()
    if recipe not in available:
        guess = guide.did_you_mean(recipe, available)
        maybe = f" Did you mean {guess!r}?" if guess else ""
        raise FatalError(f"unknown recipe: {recipe!r} (available: {', '.join(available)}).{maybe}")

    src_root = resources.files("arsenal") / _RECIPES_DIRNAME / recipe
    entries = list(_recipe_files(src_root, Path()))

    try:
        for relative, _ in entries:
            if (dest / relative).exists():
                raise FatalError(f"refusing to overwrite existing file: {dest / relative}")
        for relative, entry in entries:
            target = dest / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(entry.read_bytes())
    except OSError as e:
        raise FatalError(f"cannot scaffold recipe into {dest}: {e}") from e


def _recipe_files(root: Traversable, prefix: Path) -> Iterator[tuple[Path, Traversable]]:
    """레시피의 모든 파일을 (상대 경로, 리소스)로 — 하위 디렉터리(input/ 샘플)까지."""
    for entry in sorted(root.iterdir(), key=lambda item: item.name):
        if entry.is_dir():
            if entry.name != "__pycache__":
                yield from _recipe_files(entry, prefix / entry.name)
        else:
            yield prefix / entry.name, entry


@app.command()
def init(
    recipe: str | None = typer.Argument(
        None, help="Recipe name, e.g. csv-cleanup.", autocompletion=guide.complete_recipes
    ),
    dest: Path = Path("."),
    list_recipes: bool = typer.Option(False, "--list", help="List the available recipes."),
) -> None:
    """Scaffold a project from a recipe, e.g. `arsenal init csv-cleanup`. See --list."""
    if list_recipes:
        for name in _available_recipes():
            typer.echo(name)
        return
    try:
        if recipe is None:
            raise FatalError("RECIPE argument required (use --list to see available recipes)")
        _scaffold_recipe(recipe, dest)
    except ArsenalError as e:
        raise _fatal(e) from e
    typer.echo(f"done: {recipe} scaffolded into {dest}")
    steps = [] if dest.resolve() == Path.cwd().resolve() else [f"cd {dest}"]
    steps += [
        "read README.md, then edit the specs arsenal.yaml lists as needed",
        "arsenal check",
        "arsenal run",
    ]
    for number, step in enumerate(steps, start=1):
        typer.echo(f"  {number}. {step}")


@contextlib.contextmanager
def _chdir(path: Path) -> Generator[None, None, None]:
    """상대 경로(sink `./data/...` 등)가 프로젝트 디렉터리 기준으로 풀리게 한다."""
    prev = Path.cwd()
    os.chdir(path)
    try:
        yield
    finally:
        os.chdir(prev)


def _run_pipeline(path: Path) -> None:
    """pugio 파이프라인 하나 실행 — 위임 지점(테스트가 monkeypatch하는 seam)."""
    spec = load_pipeline(path)
    report = _pugio_run_pipeline(spec)
    typer.echo(
        f"  collect {path.name}: "
        f"fetched={report.fetched} written={report.written} skipped={report.skipped}"
    )


def _run_transform(path: Path) -> None:
    """gladius 변환 하나 실행 — 위임 지점(테스트가 monkeypatch하는 seam)."""
    spec = load_transform(path)
    out = gladius_engine.run_transform(spec)
    typer.echo(f"  transform {path.name}: {out}")


def _run_dbt(path: Path) -> None:
    """Run a dbt-duckdb project through dbt's in-process CLI API."""
    if not path.is_dir():
        raise FatalError(f"dbt project not found: {path}")
    try:
        dbt_main: Any = importlib.import_module("dbt.cli.main")
        dbt_runner: Any = dbt_main.dbtRunner
    except (ImportError, AttributeError) as e:
        raise FatalError("dbt stage requires the 'dbt' extra: pip install de-arsenal[dbt]") from e
    try:
        result: Any = dbt_runner().invoke(["run", "--project-dir", str(path)])
    except Exception as e:
        raise FatalError(f"dbt run failed for {path}: {e}") from e
    if not result.success:
        detail = str(getattr(result, "exception", "unknown dbt error"))
        raise FatalError(f"dbt run failed for {path}: {detail}")
    typer.echo(f"  dbt {path}: run succeeded")


def _check_optional_tools(proj: ArsenalProject) -> None:
    """Fail before running anything if a declared stage's extra is missing."""
    if proj.streams:
        stages.require_tool("hasta")
    if proj.distributed:
        stages.require_tool("ballista")


def _run_stream(ref: StreamRef) -> None:
    report = stages.run_stream(ref)
    typer.echo(
        f"  stream {ref.spec.name}: committed={report.get('committed')} "
        f"skipped={report.get('skipped')} exhausted={report.get('exhausted')}"
    )


def _run_distributed(project_name: str, ref: DistributedRef) -> None:
    record = stages.submit_or_reconcile(project_name, ref)
    typer.echo(
        f"  distributed {ref.transform.name}: run={record.get('run_id')} "
        f"status={record.get('status')} (follow with: arsenal status)"
    )


def _record_transform(proj_dir: Path, ref: Path | DbtProjectRef, error: str | None) -> None:
    try:
        transforms.record_run(proj_dir, ref, error=error)
    except (ArsenalError, OSError) as exc:  # the run's own outcome matters more than its record
        typer.echo(f"warning: could not record the transform run: {exc}", err=True)


def _run_recorded_transform(proj_dir: Path, ref: Path | DbtProjectRef) -> None:
    """Run one transform and record the outcome for `arsenal status`."""
    try:
        if isinstance(ref, DbtProjectRef):
            _run_dbt(ref.dbt)
        else:
            _run_transform(ref)
    except Exception as exc:
        _record_transform(proj_dir, ref, str(exc) or type(exc).__name__)
        raise
    _record_transform(proj_dir, ref, None)


@app.command()
def run(project: Path = Path(".")) -> None:
    """Run arsenal.yaml in order: ingest, stream, transform, submit. A rerun resumes."""
    proj_dir = project if project.is_absolute() else project.absolute()
    try:
        proj = load_project(proj_dir / "arsenal.yaml")
        _check_optional_tools(proj)
        with _chdir(proj_dir):
            for pipeline_path in proj.pipelines:
                _run_pipeline(pipeline_path)
            for stream in proj.streams:
                _run_stream(stream)
            for transform in proj.transforms:
                _run_recorded_transform(proj_dir, transform)
            for distributed in proj.distributed:
                _run_distributed(proj.name, distributed)
    except ArsenalError as e:
        error = _fatal(e)
        guide.missing_manifest_hint(proj_dir)
        raise error from e
    parts = [f"{len(proj.pipelines)} pipeline(s)"]
    if proj.streams:
        parts.append(f"{len(proj.streams)} stream(s)")
    parts.append(f"{len(proj.transforms)} transform(s)")
    if proj.distributed:
        parts.append(f"{len(proj.distributed)} distributed run(s) submitted")
    typer.echo("done: " + ", ".join(parts))
    if guide.hints_enabled():
        with _chdir(proj_dir):
            steps = guide.look_at_data_steps(guide.outputs(proj))
        guide.hint("look at the result: " + "  or  ".join(f"`{s}`" for s in steps))


def _check_pipeline(path: Path) -> tuple[str, list[str]]:
    """Load one pipeline spec. Returns (summary, warnings); raises ArsenalError if invalid."""
    spec = load_pipeline(path)
    warnings: list[str] = []
    source = spec.source
    if (
        source.type == "file"
        and not source.allow_empty
        and not glob.glob(source.path, recursive=True)
    ):
        warnings.append(f"source.path '{source.path}' matches no files yet")
    return f"{source.type} -> {spec.sink.type}", warnings


@app.command()
def check(project: Path = Path(".")) -> None:
    """Validate arsenal.yaml and the specs it lists. Runs nothing and writes nothing."""
    proj_dir = project if project.is_absolute() else project.absolute()
    try:
        proj = load_project(proj_dir / "arsenal.yaml")
    except ArsenalError as e:
        error = _fatal(e)
        guide.missing_manifest_hint(proj_dir)
        raise error from e
    errors = 0
    with _chdir(proj_dir):
        for path in proj.pipelines:
            try:
                summary, warnings = _check_pipeline(path)
            except ArsenalError as e:
                errors += 1
                typer.echo(f"error  {path.name}: {e}", err=True)
                continue
            typer.echo(f"ok     {path.name}: {summary}")
            for warning in warnings:
                typer.echo(f"warn   {path.name}: {warning}")
        for transform in proj.transforms:
            if isinstance(transform, DbtProjectRef):
                typer.echo(f"skip   {transform.dbt.name}: dbt projects are not checked")
                continue
            try:
                compile_sql(load_transform(transform))
            except ArsenalError as e:
                errors += 1
                typer.echo(f"error  {transform.name}: {e}", err=True)
                continue
            typer.echo(f"ok     {transform.name}: compiles")
        for stream in proj.streams:
            typer.echo(f"skip   {stream.spec.name}: stream specs are not checked")
        for distributed in proj.distributed:
            typer.echo(f"skip   {distributed.transform.name}: distributed runs are not checked")
    if errors:
        typer.echo(f"{errors} file(s) with errors", err=True)
        guide.hint("fix the files above, then run `arsenal check` again.")
        raise typer.Exit(EXIT_FAILURES)
    typer.echo("all specs valid")
    guide.hint("next: `arsenal run`")


@app.command()
def status(
    project: Path = Path("."),
    max_age_seconds: float | None = typer.Option(
        None,
        "--max-age-seconds",
        min=0.001,
        help="Freshness limit for pipelines and transforms, as in `pugio status`; stale exits 1",
    ),
    offline: bool = typer.Option(
        False,
        "--offline",
        help="Do not ask Kafka brokers how far behind the streams are; judge by the last commit",
    ),
) -> None:
    """Pipelines, streams, transforms and distributed runs in arsenal.yaml (JSON)."""
    proj_dir = project if project.is_absolute() else project.absolute()
    try:
        dataset_path = proj_dir / dataset.STORE
        summary = dataset.status_report(dataset_path) if dataset_path.exists() else None
        if summary is not None and not (proj_dir / "arsenal.yaml").exists():
            alert = summary["state"] != "published"
            dataset.emit({"project": proj_dir.name, "dataset": summary, "alert": alert})
            if alert:
                raise typer.Exit(EXIT_FAILURES)
            return
        proj = load_project(proj_dir / "arsenal.yaml")
        _check_optional_tools(proj)
        with _chdir(proj_dir):
            pipelines = [
                transforms.apply_freshness(entry, entry["last_completed_at"], max_age_seconds)
                for entry in (stages.pipeline_status(path) for path in proj.pipelines)
            ]
            streams = [stages.stream_status(ref, offline=offline) for ref in proj.streams]
            journal = transforms.read_journal(proj_dir)
            transform_entries = [
                transforms.transform_status(proj_dir, ref, journal, max_age_seconds)
                for ref in proj.transforms
            ]
            distributed = [stages.distributed_status(proj.name, ref) for ref in proj.distributed]
        catalog = stages.catalog_status(proj_dir)
    except duckdb.Error as exc:
        raise _fatal(FatalError(str(exc))) from exc
    except ArsenalError as e:
        error = _fatal(e)
        guide.missing_manifest_hint(proj_dir)
        raise error from e
    alerts = (
        [p for p in pipelines if p["alert"]]
        + [t for t in transform_entries if t["alert"]]
        + [s for s in streams if stages.needs_attention(s)]
        + [d for d in distributed if stages.needs_attention(d)]
    )
    payload: dict[str, Any] = {
        "project": proj.name,
        "pipelines": pipelines,
        "streams": streams,
        "transforms": transform_entries,
        "distributed": distributed,
        "alert": bool(alerts) or bool(catalog and catalog["alert"]),
    }
    if summary is not None:
        payload["dataset"] = summary
        payload["alert"] |= summary["state"] != "published"
    if catalog is not None:
        payload["catalog"] = catalog
    typer.echo(json.dumps(payload, sort_keys=True, default=str))
    if payload["alert"]:
        guide.hint(
            'look for "alert": true above. `arsenal run` resumes where it stopped; '
            "`arsenal guide` sums it up."
        )
        raise typer.Exit(EXIT_FAILURES)


_QUERY_FORMATS = ("table", "csv", "jsonl")


def complete_format(incomplete: str) -> list[str]:
    return [f for f in _QUERY_FORMATS if f.startswith(incomplete)]


@app.command()
def query(
    sql: str,
    fmt: str = typer.Option(
        "table", "--format", help="table | csv | jsonl", autocompletion=complete_format
    ),
) -> None:
    """Run SQL over the ingested and transformed Parquet files.

    Read files by path, e.g. "SELECT count(*) FROM './data/clean/*.parquet'"."""
    try:
        result = gladius_engine.query(sql)
    except ArsenalError as e:
        error = _fatal(e)
        if "does not exist" in str(e) or "No files found" in str(e):
            guide.hint(
                "query reads files by path, e.g. FROM './data/clean/*.parquet'. "
                "`arsenal guide` lists this project's outputs."
            )
        raise error from e

    if fmt == "table":
        gladius_engine.show(result)
    elif fmt == "csv":
        pa_csv.write_csv(  # pyright: ignore[reportPrivateImportUsage, reportUnknownMemberType]
            result, sys.stdout.buffer
        )
    elif fmt == "jsonl":
        # DuckDB serializes its numeric and temporal types without dropping decimal precision.
        with duckdb.connect() as con:
            con.register("query_result", result)
            rows = con.execute("SELECT to_json(struct_pack(*COLUMNS(*))) FROM query_result")
            while batch := rows.fetchmany(1024):
                for (line,) in batch:
                    typer.echo(line)
    else:
        typer.echo(f"error: unsupported --format: {fmt!r} (table | csv | jsonl)", err=True)
        raise typer.Exit(EXIT_TOOL_ERROR)


@app.command()
def peek(
    source: str = typer.Argument(..., autocompletion=guide.complete_paths),
    rows: int = typer.Option(5, "--rows", min=0, max=100, help="Sample rows to show."),
    dataset_name: str | None = typer.Option(
        None, "--dataset", help="Dataset name for sensitivity.yaml keys (default: from the path)."
    ),
    show_sensitive: bool = typer.Option(
        False,
        "--show-sensitive",
        help="Show sensitive values unmasked (a person at a terminal only).",
    ),
) -> None:
    """First look at a table: schema, NULL share, min/max, sample rows (sensitive values ***).

    SOURCE is a path or glob DuckDB can read, or `<file>.duckdb:<table>`."""
    try:
        report = peek_source(
            source,
            rows=rows,
            dataset=dataset_name,
            show_sensitive=show_sensitive,
            overrides=load_overrides(Path.cwd()),
        )
    except ArsenalError as e:
        raise _fatal(e) from e
    typer.echo(render_report(report))


@app.command("guide")
def guide_(project: Path = Path(".")) -> None:
    """Where this folder stands and which command to run next. Reads only."""
    proj_dir = project if project.is_absolute() else project.absolute()
    with _chdir(proj_dir):
        lines = guide.guide_lines(proj_dir)
    for line in lines:
        typer.echo(line)


INSTALL_HINT = (
    "arsenal eval needs Censor: pip install de-censor "
    "(or: uv tool install de-arsenal --with de-censor)"
)


@app.command(
    "eval",
    # No help option of its own: `arsenal eval --help` shows Censor's options, which it forwards.
    context_settings={
        "allow_extra_args": True,
        "ignore_unknown_options": True,
        "help_option_names": [],
    },
)
def eval_(ctx: typer.Context) -> None:
    """Grade this project with Censor. Same arguments as `censor audit`."""
    try:
        from censor.cli import run_cli
    except ModuleNotFoundError as e:
        if e.name not in ("censor", "censor.cli"):
            raise  # Censor is installed but broken: show the real error, not an install hint
        typer.echo(INSTALL_HINT, err=True)
        raise typer.Exit(EXIT_TOOL_ERROR) from None
    code = run_cli(["audit", *ctx.args])
    if code:
        raise typer.Exit(code)


# 개별 도구는 서브커맨드로 그대로 노출 — 우산은 감싸되 가리지 않는다
app.add_typer(dataset.app, name="dataset")
app.add_typer(pugio_app, name="collect", help="Ingest (pugio).")
app.add_typer(gladius_app, name="transform", help="Transform and query (gladius).")


if __name__ == "__main__":
    app()
