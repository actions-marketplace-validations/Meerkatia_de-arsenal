"""Build a SQL model beside its table, check the result, and publish it only if it passes.

A model is a file with one ``CREATE OR REPLACE TABLE x ... AS SELECT ...``. Run as is, it
replaces ``x`` whatever comes out. Here each model is

1. built into ``x__libra_audit`` with the same table options,
2. compared with the current ``x`` in aggregate, like ``libra diff``, against conditions that
   must not hold,
3. published with the model's own statement, reading the audited table instead of running the
   query again, so what lands is what was checked.

A blocked model leaves ``x`` as it was and its audit table in place to look at. Models that
read from a blocked or failed one are skipped.

An audit table rather than an Iceberg branch: a branch shares its table's schema, so a model
that adds or drops a column would change ``x`` before any check, and a branch write silently
goes to ``x`` when the table lacks the ``write.wap.enabled`` property.

A model with an ``incremental`` block rebuilds only the time windows that new source rows fall
in, checks those, and merges them into ``x`` (see :mod:`libra.incremental`). Any other model is
left alone when nothing it reads has changed (see :mod:`libra.inputs`).
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import time
import uuid
from collections.abc import Callable, Generator, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any, Literal

import sqlglot
import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator
from sqlglot import exp
from sqlglot.errors import SqlglotError

from arsenal_core.errors import ArsenalError, FatalError
from arsenal_core.yaml_io import substitute_env, yaml_error_summary
from libra.compare import Builder, Query, Report, plain, run
from libra.contract import Contract, score
from libra.contract import load as load_contract
from libra.incremental import (
    IncrementalSpec,
    Plan,
    Published,
    Slice,
    SnapshotWriter,
    Source,
    check_source,
    fingerprint,
    make_plan,
    merge_statement,
    open_source,
    slice_views,
)
from libra.inputs import (
    Built,
    Inputs,
    Seen,
    find_inputs,
    linked,
    look,
    same_table,
    would_repeat,
)
from libra.report import Condition, failed, parse_conditions, to_text
from libra.schedule import run_all
from libra.sources import JINJA_MARKERS, read_file
from libra.writers import DuckDBWriter, SparkWriter, Writer

AUDIT_SUFFIX = "__libra_audit"
# Conditions that block a model unless its own `block_on` says otherwise for that metric.
DEFAULT_CONDITIONS = (
    "rows_after==0",
    "rows_drop_pct>50",
    "columns_removed>0",
    "columns_retyped>0",
    "columns_emptied>0",
)
KEY_CONDITIONS = ("null_keys>0", "dup_keys>0")
CONTRACT_CONDITION = "contract_failing>0"
# How unlikely an all-NULL column among the new rows must be before it counts as emptied.
_EMPTIED_CHANCE = 0.001

# Runs of one spec queue up, e.g. one timer per feed. After this long the later one gives up.
LOCK_WAIT_SECONDS = 600.0

Status = Literal[
    "published", "unchanged", "passed", "verified", "blocked", "differs", "failed", "skipped"
]
# After any other status, models that read this one are skipped.
_USABLE = ("published", "unchanged", "passed", "verified")


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class SparkSpec(_Frozen):
    type: Literal["spark"]
    # Spark Connect address. Without it SPARK_REMOTE is read, as every Spark client does.
    remote: str | None = None


class DuckDBSpec(_Frozen):
    type: Literal["duckdb"]
    database: str


class ModelSpec(_Frozen):
    sql: str
    key: list[str] = Field(default_factory=list)
    block_on: list[str] = Field(default_factory=list)
    accept: list[str] = Field(default_factory=list)
    contract: str | None = None
    incremental: IncrementalSpec | None = None
    # False for a model whose result changes on its own, e.g. through a user-defined function.
    skip_unchanged: bool = True

    @model_validator(mode="after")
    def _windows_are_merged_by_key(self) -> ModelSpec:
        if self.incremental is not None and self.incremental.bucket not in self.key:
            raise ValueError(
                f"an incremental model needs a key that includes {self.incremental.bucket}"
            )
        return self


class PublishSpec(_Frozen):
    name: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
    engine: Annotated[SparkSpec | DuckDBSpec, Field(discriminator="type")]
    models: list[ModelSpec] = Field(min_length=1)
    state_dir: str = ".arsenal"
    # Models that do not depend on each other may be published at the same time.
    jobs: int = Field(default=1, ge=1, le=16)

    @model_validator(mode="after")
    def _incremental_needs_snapshots(self) -> PublishSpec:
        if self.engine.type != "spark" and any(m.incremental for m in self.models):
            raise ValueError("incremental models need Iceberg tables, so engine.type: spark")
        return self


@dataclass(frozen=True)
class Model:
    """A model file taken apart by position, so the SQL that runs is the SQL that was written."""

    spec: ModelSpec
    label: str
    table: str
    audit: str
    before_name: str
    options: str
    body: str
    inputs: Inputs
    contract: Contract | None
    source: Source | None = None

    @property
    def name(self) -> str:
        return _plain_name(self.table)

    @property
    def reads(self) -> list[str]:
        return list(self.inputs.tables)

    def build_audit(self, plan: Plan | None = None) -> str:
        body = self.body
        if self.source is not None and plan is not None and plan.snapshot is not None:
            body = self.source.read(plan.snapshot, plan.ranges)
        return f"{self.before_name}{self.audit}{self.options}{body}"

    def publish(self) -> str:
        return f"{self.before_name}{self.table}{self.options}SELECT * FROM {self.audit}"

    def fingerprint(self) -> str | None:
        statement = f"{self.before_name}{self.table}{self.options}{self.body}"
        if self.source is not None:
            return fingerprint(statement, self.source.spec, self.spec.key)
        # The checks count too: a rule that was added must be tried on the same rows.
        checks = [self.spec.model_dump(), self.contract.model_dump() if self.contract else None]
        body = json.dumps([statement, checks], ensure_ascii=False, default=str)
        return hashlib.sha256(body.encode()).hexdigest()

    def conditions(self) -> list[Condition]:
        """Defaults, with the model's `block_on` in place of the ones on the same metric."""

        own = parse_conditions(self.spec.block_on, "block_on")
        defaults = [*DEFAULT_CONDITIONS, *(KEY_CONDITIONS if self.spec.key else ())]
        if self.contract is not None:
            defaults.append(CONTRACT_CONDITION)
        replaced = {c.metric for c in own}
        kept = [c for c in parse_conditions(defaults) if c.metric not in replaced]
        return kept + own


@dataclass
class Outcome:
    model: str
    table: str
    status: Status
    reasons: list[str] = field(default_factory=list[str])
    metrics: dict[str, float] = field(default_factory=dict[str, float])
    first_build: bool = False
    audit_table: str | None = None
    before_snapshot: str | None = None
    after_snapshot: str | None = None
    seconds: float = 0.0
    # Of an incremental model: what was rebuilt, and what the next run starts from.
    mode: Literal["full", "incremental"] | None = None
    why_full: str | None = None
    stretches: list[tuple[int, int]] = field(default_factory=list[tuple[int, int]])
    source_snapshot: str | None = None
    fingerprint: str | None = None
    # Of any other model: the version of each table it read, and a digest of their columns.
    inputs: dict[str, str] = field(default_factory=dict[str, str])
    input_columns: str | None = None
    # Rows of the windows just before, on both sides of the report for comparison.
    context_rows: int = 0
    report: Report | None = None

    def row(self) -> dict[str, Any]:
        """Everything but the full report, for JSON output and the ledger."""

        return {k: v for k, v in self.__dict__.items() if k != "report"}


def load_spec(path: Path) -> PublishSpec:
    try:
        body = substitute_env(yaml.safe_load(read_file(path)))
    except yaml.YAMLError as e:
        raise FatalError(f"{path}: {yaml_error_summary(e)}") from e
    try:
        return PublishSpec.model_validate(body)
    except ValidationError as e:
        first = e.errors()[0]
        where = ".".join(str(p) for p in first["loc"])
        raise FatalError(f"{path}: {where}: {first['msg']}") from e


def open_writer(spec: PublishSpec) -> Writer:
    if isinstance(spec.engine, DuckDBSpec):
        return DuckDBWriter(spec.engine.database)
    return SparkWriter(spec.engine.remote)


def _plain_name(table: str) -> str:
    return table.replace("`", "").replace('"', "").lower()


def parse_model(spec: ModelSpec, folder: Path, dialect: str) -> Model:
    path = folder / spec.sql
    text = read_file(path)
    if any(marker in text for marker in JINJA_MARKERS):
        raise FatalError(f"{path} contains template tags; compile it first and list that file")
    shape = f"{path} must be one CREATE OR REPLACE TABLE <name> ... AS SELECT ..."
    try:
        statements = [s for s in sqlglot.parse(text, read=dialect) if s is not None]
        tokens = sqlglot.tokenize(text, read=dialect)
    except SqlglotError as e:
        raise FatalError(f"{path} could not be parsed as {dialect} SQL: {e}") from e
    create = statements[0] if len(statements) == 1 else None
    if (
        not isinstance(create, exp.Create)
        or create.kind != "TABLE"
        or not create.args.get("replace")
        or not isinstance(create.args.get("expression"), exp.Query)
        or not isinstance(create.this, exp.Table)
    ):
        raise FatalError(shape)
    if create.find(exp.LocationProperty) is not None:
        raise FatalError(f"{path} sets LOCATION; the audit table would write over the same files")
    while tokens and _kind(tokens[-1]) == "SEMICOLON":
        tokens.pop()
    first, last, body = _positions(tokens, shape)
    target = create.this.copy()
    target.set("this", exp.to_identifier(target.name + AUDIT_SUFFIX, quoted=True))
    query: Any = create.args["expression"]
    source = None
    if spec.incremental is not None:
        source = open_source(spec.incremental, query, text, tokens[body:], str(path))
    return Model(
        spec=spec,
        label=spec.sql,
        table=text[tokens[first].start : tokens[last].end + 1],
        audit=target.sql(dialect=dialect),
        before_name=text[tokens[0].start : tokens[first].start],
        options=text[tokens[last].end + 1 : tokens[body].start],
        body=text[tokens[body].start : tokens[-1].end + 1],
        inputs=find_inputs(query, dialect),
        contract=load_contract(folder / spec.contract) if spec.contract else None,
        source=source,
    )


def _kind(token: Any) -> str:
    return str(token.token_type.name)


def _positions(tokens: Sequence[Any], shape: str) -> tuple[int, int, int]:
    """Token positions of the table name's first and last part and of the query's start."""

    words = [t.text.upper() for t in tokens[:4]]
    if words != ["CREATE", "OR", "REPLACE", "TABLE"]:
        raise FatalError(shape)
    first = last = 4
    while _kind(tokens[last + 1]) == "DOT":
        last += 2
    depth = 0
    for index in range(last + 1, len(tokens)):
        kind = _kind(tokens[index])
        if kind == "L_PAREN":
            depth += 1
        elif kind == "R_PAREN":
            depth -= 1
        elif kind == "ALIAS" and depth == 0:
            return first, last, index + 1
    raise FatalError(shape)


def _emptied(
    writer: Writer, before_after: tuple[Query, Query], report: Report, first_build: bool
) -> list[str]:
    """Columns that held values and are now NULL: in every row, or in every new row.

    A table rebuilt from its whole history keeps its old values when the source renames a
    field, and only the rows added since are NULL. They are found through the key. The more
    often a column was NULL before, the more new rows it takes to call it emptied.
    """

    after, before = report.after, report.before
    nulls_before = {name: int(stats["nulls"]) for name, stats in before.columns.items()}
    had_values = {
        name: first_build or nulls_before.get(name, before.rows) < before.rows
        for name in after.columns
    }
    emptied = [
        name
        for name, stats in after.columns.items()
        if after.rows and stats["nulls"] == after.rows and had_values[name]
    ]
    if first_build or report.keys is None or not report.keys["only_after"] or not before.rows:
        return emptied
    candidates = [c for c in after.columns if had_values[c] and c not in emptied + report.key]
    if not candidates:
        return emptied
    builder = Builder(writer.dialect, *before_after)
    counts = [plain(v) for v in writer.rows(builder.new_rows(report.key, candidates))[0]]
    new_rows = int(counts[0] or 0)
    for name, filled in zip(candidates, counts[1:], strict=True):
        share = (nulls_before[name] + 1) / (before.rows + 2)
        if new_rows and not filled and share**new_rows < _EMPTIED_CHANCE:
            emptied.append(f"{name} (in all {new_rows:,} new rows)")
    return emptied


def _all(table: str) -> str:
    return f"SELECT * FROM {table}"


def _check(writer: Writer, model: Model, outcome: Outcome, part: Slice | None) -> list[str]:
    """Compare the audit table with the current one. Returns why it must not be published."""

    if part is not None:
        before, after = Query(part.before), Query(part.after)
        outcome.context_rows = part.context
    else:
        # A first build has nothing to compare with: it is held against itself, so only the
        # conditions on the new result can fail.
        before = Query(_all(model.audit if outcome.first_build else model.table))
        after = Query(_all(model.audit))
    labels = ("(first build)" if outcome.first_build else model.table, model.label)
    report = run(writer, before, after, model.spec.key, labels)
    if model.contract is not None:
        builder = Builder(writer.dialect, before, after)
        old, new = report.columns(report.before), report.columns(report.after)
        report.contract = score(writer, builder, model.contract, old, new)
    emptied = _emptied(writer, (before, after), report, outcome.first_build)
    was = report.before.rows - outcome.context_rows
    now = report.after.rows - outcome.context_rows
    extra = {
        "columns_emptied": float(len(emptied)),
        "rows_drop_pct": round(100.0 * (was - now) / was, 1) if was > now else 0.0,
    }
    outcome.report = report
    outcome.metrics = {**report.metrics(), **extra}
    return [
        f"{condition}: {', '.join(emptied)}"
        if condition.startswith("columns_emptied")
        else condition
        for condition in failed(report, model.conditions(), extra, "block_on")
    ]


def _accepted(reason: str, accept: Sequence[str]) -> bool:
    return any(c.metric in accept for c in parse_conditions([reason.split(":")[0]]))


def _plan(
    writer: Writer,
    model: Model,
    source: Source,
    outcome: Outcome,
    last: Published | None,
    full: bool,
) -> Plan:
    plan = make_plan(
        writer,
        source,
        model.table,
        exists=not outcome.first_build,
        source_now=writer.snapshot(source.table),
        table_now=outcome.before_snapshot,
        print_now=outcome.fingerprint or "",
        last=last,
        full=full,
    )
    if plan.ranges is None:
        found = writer.columns(f"SELECT * FROM {source.table}")
        check_source([(c.name, c.type) for c in found], source)
    return plan


def _nothing_new(
    writer: Writer, model: Model, outcome: Outcome, last: Built | None, full: bool
) -> bool:
    """Look at the inputs before the build, so that rows arriving during it count as new."""

    if not isinstance(writer, SnapshotWriter) or not model.spec.skip_unchanged:
        return False
    seen = look(writer, model.inputs)
    if seen is None:
        return False
    outcome.inputs, outcome.input_columns = seen.snapshots, seen.columns
    if full or outcome.first_build:
        return False
    return would_repeat(
        writer,
        model.inputs,
        last,
        table=model.table,
        fingerprint=outcome.fingerprint,
        seen=seen,
        table_now=outcome.before_snapshot,
    )


def _describe(outcome: Outcome, plan: Plan) -> None:
    outcome.mode = "full" if plan.ranges is None else "incremental"
    outcome.why_full = plan.why_full
    outcome.stretches = [(r.start, r.end) for r in plan.ranges or ()]
    outcome.source_snapshot = plan.snapshot


def _build(writer: Writer, model: Model, outcome: Outcome, plan: Plan | None) -> Slice | None:
    """Fill the audit table, and say what to compare when it holds only some windows."""

    writer.drop(model.audit)  # left by a blocked or killed run
    writer.execute(model.build_audit(plan))
    if plan is None or plan.ranges is None or model.source is None:
        return None
    if writer.columns(_all(model.audit)) == writer.columns(_all(model.table)):
        return slice_views(writer, model.table, model.audit, model.source.spec, plan.ranges)
    # The source's own columns changed under the same SQL. Only a full build can change the
    # table's columns, and only the full checks can say whether that may happen.
    _describe(outcome, Plan(plan.snapshot, None, "the result's columns changed"))
    writer.execute(model.build_audit(Plan(plan.snapshot, None)))
    return None


def _release(writer: Writer) -> None:
    if isinstance(writer, SnapshotWriter):
        with suppress(ArsenalError):
            writer.release()


def _merge(writer: Writer, model: Model, source: Source, plan: Plan) -> str:
    columns = [c.name for c in writer.columns(_all(model.table))]
    return merge_statement(
        model.table, model.audit, columns, model.spec.key, source.spec.bucket, plan.ranges or ()
    )


def publish_model(
    writer: Writer,
    model: Model,
    accept: Sequence[str],
    check_only: bool,
    last: Published | Built | None = None,
    full: bool = False,
) -> Outcome:
    outcome = Outcome(model.label, model.name, "failed", fingerprint=model.fingerprint())
    started = time.monotonic()
    plan: Plan | None = None
    try:
        outcome.first_build = not writer.exists(model.table)
        if not outcome.first_build:
            outcome.before_snapshot = writer.snapshot(model.table)
        if model.source is not None:
            published = last if isinstance(last, Published) else None
            plan = _plan(writer, model, model.source, outcome, published, full)
            _describe(outcome, plan)
            if plan.ranges == ():
                outcome.after_snapshot = outcome.before_snapshot
                outcome.status = "unchanged"
                return outcome
        elif _nothing_new(writer, model, outcome, last if isinstance(last, Built) else None, full):
            outcome.after_snapshot = outcome.before_snapshot
            outcome.status = "unchanged"
            return outcome
        part = _build(writer, model, outcome, plan)
        reasons = _check(writer, model, outcome, part)
        _release(writer)  # before the MERGE, or Spark would refresh what is held after it
        outcome.reasons = [r for r in reasons if not _accepted(r, [*accept, *model.spec.accept])]
        if outcome.reasons:
            outcome.status = "blocked"
            outcome.audit_table = _plain_name(model.audit)
            return outcome
        if not check_only:
            if not outcome.first_build and writer.snapshot(model.table) != outcome.before_snapshot:
                raise FatalError(f"{model.name} was written by someone else during the check")
            if part is not None and model.source is not None and plan is not None:
                writer.execute(_merge(writer, model, model.source, plan))
            else:
                writer.execute(model.publish())
            outcome.after_snapshot = writer.snapshot(model.table)
        outcome.status = "passed" if check_only else "published"
    except ArsenalError as e:
        outcome.reasons = [str(e)]
    finally:
        _release(writer)
        outcome.seconds = round(time.monotonic() - started, 1)
        if outcome.status not in ("blocked", "unchanged"):
            with suppress(ArsenalError):  # the next run drops it first
                writer.drop(model.audit)
    return outcome


def verify_model(writer: Writer, model: Model, last: Published | None) -> Outcome:
    """Build the whole model from the source it was last built from, and count what differs."""

    outcome = Outcome(model.label, model.name, "failed", fingerprint=model.fingerprint())
    started = time.monotonic()
    try:
        if last is None:
            raise FatalError(f"{model.name} has no incremental publication on record to verify")
        if last.fingerprint != outcome.fingerprint:
            raise FatalError(f"{model.name} changed since it was published; publish it first")
        outcome.source_snapshot = last.source_snapshot
        outcome.before_snapshot = writer.snapshot(model.table)
        writer.drop(model.audit)
        writer.execute(model.build_audit(Plan(last.source_snapshot, None)))
        columns = ", ".join(f"`{c.name}`" for c in writer.columns(_all(model.audit)))
        one = f"SELECT {columns} FROM {model.audit}"
        other = f"SELECT {columns} FROM {model.table}"
        [(missing,)] = writer.rows(f"SELECT count(*) FROM ({one} EXCEPT ALL {other}) d")
        [(extra,)] = writer.rows(f"SELECT count(*) FROM ({other} EXCEPT ALL {one}) d")
        outcome.metrics = {"rows_missing": float(missing), "rows_extra": float(extra)}
        outcome.status = "differs" if missing or extra else "verified"
        if missing or extra:
            outcome.reasons = [
                f"{missing:,} row(s) of a full build are not in the table, and {extra:,} row(s) "
                "of the table are not in a full build; --full rebuilds it"
            ]
    except ArsenalError as e:
        outcome.reasons = [str(e)]
    finally:
        outcome.seconds = round(time.monotonic() - started, 1)
        with suppress(ArsenalError):
            writer.drop(model.audit)
    return outcome


def publish(
    spec: PublishSpec,
    folder: Path,
    *,
    only: Sequence[str] = (),
    accept: Sequence[str] = (),
    check_only: bool = False,
    full: bool = False,
    verify: bool = False,
    jobs: int | None = None,
    writer: Writer | None = None,
) -> list[Outcome]:
    """Run the models in the order they are listed. Every file is parsed before any runs.

    ``full`` rebuilds every model from its whole source. ``verify`` publishes nothing
    and compares incremental models with a full build. With ``jobs`` above one, models that
    share no table run at the same time.
    """

    jobs = spec.jobs if jobs is None else jobs
    if jobs > 1 and spec.engine.type != "spark":
        raise FatalError("only engine.type: spark can publish several models at once; use jobs: 1")

    dialect = "duckdb" if spec.engine.type == "duckdb" else SparkWriter.dialect
    models = _select([parse_model(m, folder, dialect) for m in spec.models], only)
    if verify:
        models = [m for m in models if m.source is not None]
        if not models:
            raise FatalError("nothing to verify: no model here has an incremental block")
    known = {c.metric for m in models for c in m.conditions()}
    unknown = [a for a in (*accept, *(a for m in models for a in m.spec.accept)) if a not in known]
    if unknown:
        raise FatalError(
            f"accept names {', '.join(unknown)}, which nothing here blocks on; "
            f"choose from {', '.join(sorted(known))}"
        )
    outcomes: dict[int, Outcome] = {}
    stuck: set[str] = set()
    with _exclusive(spec), _ledger(spec) as ledger:
        engine = writer or open_writer(spec)

        def start(index: int) -> Callable[[], Outcome]:
            model = models[index]
            upstream = sorted(s for s in stuck if any(same_table(s, r) for r in model.reads))
            if upstream and not verify:
                reason = f"reads {', '.join(upstream)}, which was not published"
                skipped = Outcome(model.label, model.name, "skipped", [reason])
                return lambda: skipped
            last = _last_published(ledger, model)
            own = engine.sibling() if jobs > 1 and isinstance(engine, SnapshotWriter) else engine
            if verify:
                published = last if isinstance(last, Published) else None
                return lambda: verify_model(own, model, published)
            return lambda: publish_model(own, model, accept, check_only, last, full)

        def done(index: int, outcome: Outcome) -> None:
            if outcome.status not in _USABLE:
                stuck.add(models[index].name)
            outcomes[index] = outcome
            _record(ledger, outcome)

        try:
            needs = _order(engine, models) if jobs > 1 else [set[int]() for _ in models]
            run_all(needs, jobs, start, done)
        finally:
            engine.close()
    return [outcomes[index] for index in range(len(models))]


def _order(engine: Writer, models: Sequence[Model]) -> list[set[int]]:
    """For each model, the earlier ones it must wait for."""

    written = [m.name for m in models]
    versions: dict[str, str | None] = {}

    def is_open(model: Model) -> bool:
        """Whether it may read a listed model's table without naming it, through a view."""

        if not model.inputs.complete:
            return True
        for name, table in model.inputs.tables.items():
            if any(same_table(name, w) for w in written):
                continue
            if name not in versions:
                versions[name] = engine.snapshot(table)
            if versions[name] is None:
                return True
        return False

    opened = [is_open(m) for m in models]
    ends = [(m.name, m.reads) for m in models]
    return [
        {j for j in range(i) if opened[i] or opened[j] or linked(ends[j], ends[i])}
        for i in range(len(models))
    ]


def _select(models: list[Model], only: Sequence[str]) -> list[Model]:
    if not only:
        return models
    wanted = {o.lower() for o in only}

    def names(model: Model) -> set[str]:
        return {model.name, model.name.split(".")[-1], model.label.lower()}

    missing = wanted - {n for m in models for n in names(m)}
    if missing:
        raise FatalError(f"no model named {', '.join(sorted(missing))}")
    return [m for m in models if names(m) & wanted]


@contextmanager
def _exclusive(spec: PublishSpec) -> Generator[None, None, None]:
    """One run at a time per spec name. SQLite frees the lock when the process dies."""

    folder = Path(spec.state_dir)
    folder.mkdir(parents=True, exist_ok=True)
    lock = sqlite3.connect(
        folder / f"{spec.name}.libra.lock", timeout=LOCK_WAIT_SECONDS, isolation_level=None
    )
    try:
        try:
            lock.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as e:
            raise FatalError(f"another libra publish of {spec.name!r} is still running") from e
        yield
    finally:
        lock.close()


@contextmanager
def _ledger(spec: PublishSpec) -> Generator[sqlite3.Connection, None, None]:
    db = sqlite3.connect(Path(spec.state_dir) / f"{spec.name}.libra.db", isolation_level=None)
    try:
        db.execute(
            "CREATE TABLE IF NOT EXISTS publications (id TEXT PRIMARY KEY, finished_at TEXT, "
            "table_name TEXT, status TEXT, before_snapshot TEXT, after_snapshot TEXT, detail TEXT)"
        )
        yield db
    finally:
        db.close()


def _last_published(db: sqlite3.Connection, model: Model) -> Published | Built | None:
    """What the table's content was built from, if its last publication recorded it."""

    row = db.execute(
        "SELECT detail FROM publications WHERE table_name = ? "
        "AND status IN ('published', 'unchanged') ORDER BY rowid DESC LIMIT 1",
        (model.name,),
    ).fetchone()
    detail: dict[str, Any] = json.loads(row[0]) if row else {}
    print_, after = detail.get("fingerprint"), detail.get("after_snapshot")
    if not print_ or not after:
        return None
    if model.source is not None:
        source = detail.get("source_snapshot")
        return Published(print_, source, after) if source else None
    columns = detail.get("input_columns")
    return Built(print_, Seen(detail["inputs"], columns), after) if columns else None


def _record(db: sqlite3.Connection, outcome: Outcome) -> None:
    db.execute(
        "INSERT INTO publications VALUES (?, ?, ?, ?, ?, ?, ?)",
        (
            uuid.uuid4().hex,
            datetime.now(UTC).isoformat(),
            outcome.table,
            outcome.status,
            outcome.before_snapshot,
            outcome.after_snapshot,
            json.dumps(outcome.row(), ensure_ascii=False),
        ),
    )


def render(outcomes: Sequence[Outcome]) -> str:
    out: list[str] = []
    for o in outcomes:
        head = f"{o.status.upper():<10} {o.table}"
        if o.report is not None:
            was = "new" if o.first_build else f"{o.report.before.rows - o.context_rows:,}"
            head += f"  rows {was} -> {o.report.after.rows - o.context_rows:,}"
            head += " in the rebuilt windows" if o.mode == "incremental" else ""
        out.append(f"{head}  ({o.seconds:.1f}s)" if o.seconds else head)
        if o.mode == "full" and not o.first_build:
            out.append(f"  rebuilt in full: {o.why_full}")
        out += [f"  {reason}" for reason in o.reasons]
        if o.status == "blocked" and o.report is not None:
            out.append(f"  {o.table} was not changed; the new result is in {o.audit_table}")
            out += ["", *(f"  {line}".rstrip() for line in to_text(o.report, []).splitlines()), ""]
    return "\n".join(out).rstrip()
