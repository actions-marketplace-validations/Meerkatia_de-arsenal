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
"""

from __future__ import annotations

import json
import sqlite3
import time
import uuid
from collections.abc import Generator, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any, Literal

import sqlglot
import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from sqlglot import exp
from sqlglot.errors import SqlglotError

from arsenal_core.errors import ArsenalError, FatalError
from arsenal_core.yaml_io import substitute_env, yaml_error_summary
from libra.compare import Builder, Query, Report, plain, run
from libra.contract import Contract, score
from libra.contract import load as load_contract
from libra.report import Condition, failed, parse_conditions, to_text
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

Status = Literal["published", "passed", "blocked", "failed", "skipped"]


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


class PublishSpec(_Frozen):
    name: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
    engine: Annotated[SparkSpec | DuckDBSpec, Field(discriminator="type")]
    models: list[ModelSpec] = Field(min_length=1)
    state_dir: str = ".arsenal"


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
    reads: frozenset[str]
    contract: Contract | None

    @property
    def name(self) -> str:
        return _plain_name(self.table)

    def build_audit(self) -> str:
        return f"{self.before_name}{self.audit}{self.options}{self.body}"

    def publish(self) -> str:
        return f"{self.before_name}{self.table}{self.options}SELECT * FROM {self.audit}"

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


def _table_name(table: exp.Table) -> str:
    return ".".join(part.name for part in table.parts).lower()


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
    return Model(
        spec=spec,
        label=spec.sql,
        table=text[tokens[first].start : tokens[last].end + 1],
        audit=target.sql(dialect=dialect),
        before_name=text[tokens[0].start : tokens[first].start],
        options=text[tokens[last].end + 1 : tokens[body].start],
        body=text[tokens[body].start : tokens[-1].end + 1],
        reads=frozenset(_table_name(t) for t in query.find_all(exp.Table)),
        contract=load_contract(folder / spec.contract) if spec.contract else None,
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


def _emptied(writer: Writer, model: Model, report: Report, first_build: bool) -> list[str]:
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
    builder = Builder(writer.dialect, Query(_all(model.table)), Query(_all(model.audit)))
    counts = [plain(v) for v in writer.rows(builder.new_rows(report.key, candidates))[0]]
    new_rows = int(counts[0] or 0)
    for name, filled in zip(candidates, counts[1:], strict=True):
        share = (nulls_before[name] + 1) / (before.rows + 2)
        if new_rows and not filled and share**new_rows < _EMPTIED_CHANCE:
            emptied.append(f"{name} (in all {new_rows:,} new rows)")
    return emptied


def _all(table: str) -> str:
    return f"SELECT * FROM {table}"


def _check(writer: Writer, model: Model, outcome: Outcome) -> list[str]:
    """Compare the audit table with the current one. Returns why it must not be published."""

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
    emptied = _emptied(writer, model, report, outcome.first_build)
    was, now = report.before.rows, report.after.rows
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


def publish_model(writer: Writer, model: Model, accept: Sequence[str], check_only: bool) -> Outcome:
    outcome = Outcome(model.label, model.name, "failed")
    started = time.monotonic()
    try:
        outcome.first_build = not writer.exists(model.table)
        if not outcome.first_build:
            outcome.before_snapshot = writer.snapshot(model.table)
        writer.drop(model.audit)  # left by a blocked or killed run
        writer.execute(model.build_audit())
        reasons = _check(writer, model, outcome)
        outcome.reasons = [r for r in reasons if not _accepted(r, [*accept, *model.spec.accept])]
        if outcome.reasons:
            outcome.status = "blocked"
            outcome.audit_table = _plain_name(model.audit)
            return outcome
        if not check_only:
            if not outcome.first_build and writer.snapshot(model.table) != outcome.before_snapshot:
                raise FatalError(f"{model.name} was written by someone else during the check")
            writer.execute(model.publish())
            outcome.after_snapshot = writer.snapshot(model.table)
        outcome.status = "passed" if check_only else "published"
    except ArsenalError as e:
        outcome.reasons = [str(e)]
    finally:
        outcome.seconds = round(time.monotonic() - started, 1)
        if outcome.status != "blocked":
            with suppress(ArsenalError):  # the next run drops it first
                writer.drop(model.audit)
    return outcome


def publish(
    spec: PublishSpec,
    folder: Path,
    *,
    only: Sequence[str] = (),
    accept: Sequence[str] = (),
    check_only: bool = False,
    writer: Writer | None = None,
) -> list[Outcome]:
    """Run the models in the order they are listed. Every file is parsed before any runs."""

    dialect = "duckdb" if spec.engine.type == "duckdb" else SparkWriter.dialect
    models = _select([parse_model(m, folder, dialect) for m in spec.models], only)
    known = {c.metric for m in models for c in m.conditions()}
    unknown = [a for a in (*accept, *(a for m in models for a in m.spec.accept)) if a not in known]
    if unknown:
        raise FatalError(
            f"accept names {', '.join(unknown)}, which nothing here blocks on; "
            f"choose from {', '.join(sorted(known))}"
        )
    outcomes: list[Outcome] = []
    stuck: set[str] = set()
    with _exclusive(spec), _ledger(spec) as ledger:
        engine = writer or open_writer(spec)
        try:
            for model in models:
                upstream = sorted(model.reads & stuck)
                if upstream:
                    reason = f"reads {', '.join(upstream)}, which was not published"
                    outcome = Outcome(model.label, model.name, "skipped", [reason])
                else:
                    outcome = publish_model(engine, model, accept, check_only)
                if outcome.status not in ("published", "passed"):
                    stuck.add(model.name)
                outcomes.append(outcome)
                _record(ledger, outcome)
        finally:
            engine.close()
    return outcomes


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
            was = "new" if o.first_build else f"{o.report.before.rows:,}"
            head += f"  rows {was} -> {o.report.after.rows:,}"
        out.append(f"{head}  ({o.seconds:.1f}s)" if o.seconds else head)
        out += [f"  {reason}" for reason in o.reasons]
        if o.status == "blocked" and o.report is not None:
            out.append(f"  {o.table} was not changed; the new result is in {o.audit_table}")
            out += ["", *(f"  {line}".rstrip() for line in to_text(o.report, []).splitlines()), ""]
    return "\n".join(out).rstrip()
