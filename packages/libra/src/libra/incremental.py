"""Rebuild only the time windows that new source rows fall in.

A model that groups one append-only table by a time window gives, for each window, a result
that depends on that window's source rows and nothing else. So after new rows arrive it is
enough to recompute the windows they fall in, from all of those windows' rows, and to merge
them into the table. A row that arrives days late is new as well, so its old window is rebuilt.

:func:`check_shape` refuses a query for which that is not true. It accepts few shapes on
purpose: a wrong "yes" would leave wrong rows in the table without any error.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Protocol, TypeAlias, runtime_checkable

import duckdb
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlglot import exp

from arsenal_core.errors import FatalError
from libra.engines import Column

_UNIT_MS = {"s": 1_000, "m": 60_000, "h": 3_600_000, "d": 86_400_000}
# How many windows before the newest new one are looked at beside it.
_CONTEXT_WINDOWS = 12
# More separate stretches of time than this make the filters slower than reading everything.
MAX_RANGES = 200
GONE = "__libra_gone"
# A sqlglot syntax tree node; the class behind its `Expression` name depends on the version.
_Node: TypeAlias = Any
# Operations after which the rows between two source snapshots are exactly the appended ones.
# A `replace` (compaction) only moves rows between files.
_KEEPS_ROWS = frozenset({"append", "replace"})


class IncrementalSpec(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    source: str = Field(description="The append-only Iceberg table the model reads.")
    time: str = Field(description="Its time column, in epoch milliseconds.")
    window: str = Field(description="The window the model groups by, such as 5m, 1h or 1d.")
    bucket: str = Field(description="The result column that holds the window's start.")

    @field_validator("window")
    @classmethod
    def _window_is_a_duration(cls, value: str) -> str:
        if not re.fullmatch(r"[1-9][0-9]*[smhd]", value):
            raise ValueError("window must be a whole number and s, m, h or d, such as 5m")
        return value

    @property
    def width(self) -> int:
        return int(self.window[:-1]) * _UNIT_MS[self.window[-1]]


@dataclass(frozen=True)
class Snapshot:
    id: str
    parent: str | None
    operation: str


@runtime_checkable
class SnapshotWriter(Protocol):
    """What an engine must offer beyond ``Writer`` for incremental models."""

    def snapshot(self, table: str) -> str | None: ...

    def snapshots(self, table: str) -> list[Snapshot]: ...

    def columns(self, sql: str) -> list[Column]: ...

    def sibling(self) -> Any:
        """Another writer of the same session, for one thread. What it holds is its own."""
        ...

    def appended_windows(
        self, table: str, start: str, end: str, time: str, width: int
    ) -> list[int | None]:
        """Start of every window that rows appended after ``start``, up to ``end``, fall in."""
        ...

    def hold(self, name: str, sql: str) -> None:
        """Keep a small result in the engine under ``name``, so that it is read once."""
        ...

    def release(self) -> None:
        """Forget every held result. Nothing held is fine."""
        ...


@dataclass(frozen=True)
class Range:
    """Neighbouring windows as one half-open stretch of time."""

    start: int
    end: int


@dataclass(frozen=True)
class Source:
    """The model's query, cut open where it names the source table."""

    spec: IncrementalSpec
    head: str
    table: str
    tail: str
    alias: str | None  # the name to give the source when the query gives it none
    # GROUP BY names the window by its result name; a source column of that name would win.
    grouped_by_name: bool

    def read(self, snapshot: str, ranges: Sequence[Range] | None) -> str:
        """The query, reading the source as of ``snapshot`` and only ``ranges`` of it."""

        where = "" if ranges is None else f" WHERE {within(ident(self.spec.time), ranges)}"
        name = f" AS {ident(self.alias)}" if self.alias else ""
        inner = f"(SELECT * FROM {self.table} VERSION AS OF {int(snapshot)}{where}){name}"
        return f"{self.head}{inner}{self.tail}"


@dataclass(frozen=True)
class Published:
    """The state of an incremental model's last publication, from the ledger."""

    fingerprint: str
    source_snapshot: str
    table_snapshot: str


@dataclass(frozen=True)
class Plan:
    """What to rebuild. ``ranges`` is None for everything and empty for nothing."""

    snapshot: str | None
    ranges: tuple[Range, ...] | None
    why_full: str | None = None


def ident(name: str) -> str:
    return exp.to_identifier(name, quoted=True).sql(dialect="spark")


def within(column: str, ranges: Sequence[Range]) -> str:
    parts = [f"({column} >= {r.start} AND {column} < {r.end})" for r in ranges]
    return f"({' OR '.join(parts)})"


def join_windows(starts: Sequence[int], width: int) -> tuple[Range, ...]:
    out: list[Range] = []
    for start in sorted(set(starts)):
        if out and out[-1].end == start:
            out[-1] = Range(out[-1].start, start + width)
        else:
            out.append(Range(start, start + width))
    return tuple(out)


def fingerprint(statement: str, spec: IncrementalSpec, key: Sequence[str]) -> str:
    """Changes whenever old windows may no longer agree with newly built ones."""

    body = json.dumps([statement, spec.model_dump(), list(key)], ensure_ascii=False)
    return hashlib.sha256(body.encode()).hexdigest()


# -- Is a window's result a function of that window's rows? --------------------------------


def open_source(
    spec: IncrementalSpec, query: exp.Query, text: str, tokens: Sequence[Any], label: str
) -> Source:
    """Check the query's shape and find where it names the source. ``tokens`` are the query's."""

    try:
        table, grouped_by_name = _check_shape(spec, query)
    except _Refused as e:
        raise FatalError(f"{label} cannot be incremental: {e}") from e
    first, last = _source_tokens(table, tokens, label)
    return Source(
        spec=spec,
        head=text[tokens[0].start : tokens[first].start],
        table=text[tokens[first].start : tokens[last].end + 1],
        tail=text[tokens[last].end + 1 : tokens[-1].end + 1],
        alias=None if table.alias else table.name,
        grouped_by_name=grouped_by_name,
    )


class _Refused(Exception):
    pass


def _full_name(table: exp.Table) -> str:
    return ".".join(part.name for part in table.parts).lower()


_ALLOWED_CLAUSES = frozenset(
    ("hint", "distinct", "expressions", "from", "laterals", "where", "group", "having", "order")
    + ("with",)
)
# Give another answer on another day, so old windows would not match a full rebuild.
_UNSTABLE = (exp.Rand, exp.Randn)
_UNSTABLE_NAMES = frozenset(
    {"random", "shuffle", "uniform", "randstr", "reflect", "java_method", "try_reflect"}
)
# Written without parentheses these look like columns.
_UNSTABLE_WORDS = frozenset({"localtimestamp", "current_user", "session_user", "current_catalog"})


def is_unstable(node: _Node) -> bool:
    """Whether a part of a query can answer differently on the same rows."""

    if isinstance(node, exp.Column) and not node.table and node.name.lower() in _UNSTABLE_WORDS:
        return True
    if isinstance(node, _UNSTABLE):
        return True
    if not isinstance(node, exp.Func) or isinstance(node.parent, exp.Window):
        return False
    # now(), current_date, uuid(), unix_timestamp(): without an input the answer is not data.
    name = node.name.lower() if isinstance(node, exp.Anonymous) else ""
    inputs = node.expressions if name else [v for v in node.args.values() if v]
    return name in _UNSTABLE_NAMES or not inputs


def _check_shape(spec: IncrementalSpec, query: exp.Query) -> tuple[exp.Table, bool]:
    for node in query.walk():
        if is_unstable(node):
            raise _Refused(f"{node.sql(dialect='spark')} changes from run to run")
        if isinstance(node, exp.Column) and node.args.get("db") is not None:
            raise _Refused(f"write {node.sql(dialect='spark')} without the table's full name")
    shape = _Shape(spec)
    windows = shape.visit(query, {})
    if shape.selects != sum(1 for _ in query.find_all(exp.Select)):
        raise _Refused("a query inside an expression is not supported")
    if shape.source is None:
        raise _Refused(f"it does not read {spec.source}")
    if spec.bucket.lower() not in windows:
        raise _Refused(
            f"the result has no column {spec.bucket} holding the {spec.window} window's start, "
            f"such as CAST(floor({spec.time} / {spec.width}) AS BIGINT) * {spec.width}"
        )
    return shape.source, shape.grouped_by_name


def _clause(query: exp.Select, name: str) -> Any:
    """sqlglot renamed the arguments that are Python keywords: ``from`` became ``from_``."""

    return query.args.get(f"{name}_") or query.args.get(name)


class _Shape:
    """Follows the window column from the source up to the result, one SELECT at a time."""

    def __init__(self, spec: IncrementalSpec) -> None:
        self.spec = spec
        self.source: exp.Table | None = None
        self.selects = 0
        self.grouped_by_name = False

    def visit(self, query: _Node, ctes: dict[str, _Node]) -> set[str]:
        """Names of the output columns that hold the window's start."""

        if not isinstance(query, exp.Select):
            raise _Refused("UNION and other set operations are not supported")
        self.selects += 1
        for clause, value in query.args.items():
            if value and clause.strip("_") not in _ALLOWED_CLAUSES:
                word = clause.strip("_").replace("_", " ").upper()
                raise _Refused(f"{word} can reach across windows")
        scope = dict(ctes)
        with_ = _clause(query, "with")
        if with_ is not None:
            if with_.args.get("recursive"):
                raise _Refused("a recursive query is not supported")
            for cte in with_.expressions:
                scope[cte.alias.lower()] = cte.this
        inner, name = self._from(query, scope)

        def is_window(e: _Node) -> bool:
            e = e.unalias().unnest()
            if any(c.table and c.table.lower() != name for c in e.find_all(exp.Column)):
                return False  # a field of a struct that LATERAL VIEW or explode() made
            if inner is None:
                return self._is_window_of_source(e)
            return isinstance(e, exp.Column) and e.name.lower() in inner

        found = {e.alias_or_name.lower() for e in query.expressions if is_window(e)}
        if inner is not None and any(isinstance(e, exp.Star) for e in query.expressions):
            if any(
                v for e in query.expressions if isinstance(e, exp.Star) for v in e.args.values()
            ):
                raise _Refused("SELECT * EXCEPT and REPLACE are not supported")
            found |= inner
        self._check_groups(query, is_window, set() if inner is not None else found)
        if query.args.get("distinct") is not None and not found:
            raise _Refused("DISTINCT without the window's column combines windows")
        return found

    def _from(self, query: exp.Select, scope: dict[str, _Node]) -> tuple[set[str] | None, str]:
        """The window columns of what this SELECT reads, and the name it reads them under.

        None instead of the columns when it reads the source itself.
        """

        from_ = _clause(query, "from")
        relation = from_.this if from_ is not None else None
        if isinstance(relation, exp.Subquery):
            if set(k for k, v in relation.args.items() if v) - {"this", "alias"}:
                raise _Refused("a sampled or pivoted subquery is not supported")
            return self.visit(relation.this, scope), relation.alias.lower()
        if not isinstance(relation, exp.Table):
            raise _Refused("every SELECT must read one table or subquery")
        if set(k for k, v in relation.args.items() if v) - {"this", "db", "catalog", "alias"}:
            raise _Refused(f"{relation.sql(dialect='spark')} must be read whole")
        name, short = _full_name(relation), relation.alias_or_name.lower()
        if name in scope:
            return self.visit(scope[name], {k: v for k, v in scope.items() if k != name}), short
        if name != self.spec.source.replace("`", "").lower():
            raise _Refused(
                f"it reads {name}, whose changes would go unnoticed; only {self.spec.source} "
                "may be read"
            )
        if self.source is not None:
            raise _Refused(f"it reads {self.spec.source} more than once")
        self.source = relation
        return None, short

    def _check_groups(self, query: exp.Select, is_window: Any, aliases: set[str]) -> None:
        """Rows may only be combined with rows of the same window."""

        def names_window(e: _Node) -> bool:
            if isinstance(e, exp.Literal) and not e.is_string:  # GROUP BY 2
                index = int(e.name) - 1
                chosen = list(query.expressions)
                return 0 <= index < len(chosen) and bool(is_window(chosen[index]))
            if is_window(e):
                return True
            by_name = isinstance(e, exp.Column) and not e.table and e.name.lower() in aliases
            self.grouped_by_name |= by_name
            return by_name

        group = query.args.get("group")
        if group is not None:
            if set(k for k, v in group.args.items() if v) - {"expressions"}:
                raise _Refused("ROLLUP, CUBE and GROUPING SETS combine windows")
            if not any(map(names_window, group.expressions)):
                raise _Refused(f"it groups rows without the {self.spec.window} window")
        for node in query.walk(prune=lambda n: n is not query and isinstance(n, exp.Query)):
            if isinstance(node, exp.Window):
                if not any(map(is_window, node.args.get("partition_by") or ())):
                    raise _Refused(
                        f"{node.sql(dialect='spark')} looks across windows; add the window's "
                        "column to PARTITION BY"
                    )
            elif (
                isinstance(node, exp.AggFunc)
                and group is None
                and node.find_ancestor(exp.Window, exp.Select) is query
            ):
                raise _Refused(f"{node.sql(dialect='spark')} combines all windows")

    def _is_window_of_source(self, e: _Node) -> bool:
        """Whether an expression equals the window's start, tried on times at window edges.

        The expression is only allowed to use the time column, so a few times decide it: every
        way to write a window start gives a whole multiple of the width. Times before 1970
        tell floor() from DIV and %, which round towards zero.
        """

        columns = {c.name.lower() for c in e.find_all(exp.Column)}
        if isinstance(e, exp.Column) or columns != {self.spec.time.lower()}:
            return False
        width = self.spec.width
        edges = [k * width for k in (-3, 0, 1, 2, 7, 1_700_000_000_000 // width)]
        times = [edge + shift for edge in edges for shift in (0, 1, width // 2, width - 1)]

        def on_t(node: _Node) -> _Node:
            return exp.column("t") if isinstance(node, exp.Column) else node

        sql = str(e.transform(on_t).sql(dialect="duckdb"))
        rows = ", ".join(f"(CAST({t} AS BIGINT), CAST({t - t % width} AS BIGINT))" for t in times)
        try:
            with duckdb.connect() as db:
                same = db.execute(
                    f"SELECT bool_and(({sql}) = w) FROM (VALUES {rows}) v(t, w)"
                ).fetchone()
        except duckdb.Error:
            return False
        return bool(same and same[0])


def _source_tokens(table: exp.Table, tokens: Sequence[Any], label: str) -> tuple[int, int]:
    parts = [part.name.lower() for part in table.parts]
    found: list[tuple[int, int]] = []
    for i, token in enumerate(tokens):
        if token.token_type.name != "FROM":
            continue
        names = tokens[i + 1 : i + 2 * len(parts)]
        words = [t.text.lower() for t in names]
        if words[::2] == parts and all(t.token_type.name == "DOT" for t in names[1::2]):
            found.append((i + 1, i + 2 * len(parts) - 1))
    if len(found) != 1:
        raise FatalError(f"{label}: cannot find where the query names {'.'.join(parts)}")
    return found[0]


# -- What to rebuild -----------------------------------------------------------------------


def operations_since(
    snapshots: Sequence[Snapshot], start: str, end: str, *, need_start: bool
) -> list[str] | None:
    """Operations after ``start`` up to ``end``; None when ``start`` is not known to precede it."""

    by_id = {s.id: s for s in snapshots}
    if need_start and start not in by_id:
        return None
    out: list[str] = []
    at = end
    while at != start:
        snapshot = by_id.get(at)
        if snapshot is None or snapshot.parent is None:
            return None
        out.append(snapshot.operation)
        at = snapshot.parent
    return out


def make_plan(
    writer: Any,
    source: Source,
    table: str,
    *,
    exists: bool,
    source_now: str | None,
    table_now: str | None,
    print_now: str,
    last: Published | None,
    full: bool,
) -> Plan:
    """Decide which windows to rebuild. Whenever the new rows cannot be told apart: all."""

    def everything(why: str) -> Plan:
        return Plan(source_now, None, why)

    if source_now is None or not isinstance(writer, SnapshotWriter):
        return Plan(None, None, f"{source.table} keeps no Iceberg snapshots")
    if full:
        return everything("asked for with --full")
    if not exists:
        return everything("first build")
    if last is None:
        return everything("no incremental publication on record")
    if last.fingerprint != print_now:
        return everything("the model changed")
    if table_now is None:
        return everything(f"{table} keeps no Iceberg snapshots")
    if table_now != last.table_snapshot:
        since = operations_since(
            writer.snapshots(table), last.table_snapshot, table_now, need_start=False
        )
        if since is None or set(since) - {"replace"}:
            return everything("the table was written by something else since")
    if source_now == last.source_snapshot:
        return Plan(source_now, ())
    since = operations_since(
        writer.snapshots(source.table), last.source_snapshot, source_now, need_start=True
    )
    if since is None:
        return everything("the source snapshot it was built from has expired")
    if changed := set(since) - _KEEPS_ROWS:
        return everything(f"the source had a {', '.join(sorted(changed))}, not only appends")
    if "append" not in since:
        return Plan(source_now, ())
    spec = source.spec
    windows = writer.appended_windows(
        source.table, last.source_snapshot, source_now, spec.time, spec.width
    )
    known = [w for w in windows if w is not None]
    if len(known) != len(windows):
        return everything(f"new rows have no {spec.time}")
    ranges = join_windows(known, spec.width)
    if len(ranges) > MAX_RANGES:
        return everything(f"new rows fall in {len(ranges):,} separate stretches of time")
    return Plan(source_now, ranges)


# -- Checking and merging the rebuilt windows ----------------------------------------------


@dataclass(frozen=True)
class Slice:
    """The rebuilt windows with a few before them, as they are and as they would become.

    New windows alone have nothing to be compared with, and a column that goes NULL shows only
    next to rows that still had it. ``context`` counts the rows that are the same on both sides.
    """

    before: str
    after: str
    context: int


def slice_views(
    writer: Any, table: str, audit: str, spec: IncrementalSpec, ranges: Sequence[Range]
) -> Slice:
    column = ident(spec.bucket)
    inside = within(column, ranges)
    newest = max(r.start for r in ranges)
    outside = f"{column} < {newest} AND NOT {inside}"
    [(anchor,)] = writer.rows(f"SELECT max({column}) FROM {table} WHERE {outside}")
    before, after = f"SELECT * FROM {table} WHERE {inside}", f"SELECT * FROM {audit}"
    near = "1 = 0"
    if anchor is not None:
        oldest = int(anchor) - _CONTEXT_WINDOWS * spec.width
        near = f"{column} > {oldest} AND {column} <= {int(anchor)} AND NOT {inside}"
        before = f"{before} OR ({near})"
        after = f"{after} UNION ALL SELECT * FROM {table} WHERE {near}"
    # The comparison runs several queries. On object storage each one pays again for opening
    # the same few files, which took longer than building the windows.
    # Models published at the same time share a session, so each needs names of its own.
    mark = hashlib.sha256(audit.encode()).hexdigest()[:12]
    held_before, held_after = f"libra_held_before_{mark}", f"libra_held_after_{mark}"
    writer.hold(held_before, before)
    writer.hold(held_after, after)
    [(context,)] = writer.rows(f"SELECT count(*) FROM {held_before} WHERE {near}")
    return Slice(f"SELECT * FROM {held_before}", f"SELECT * FROM {held_after}", int(context))


def check_source(columns: Sequence[tuple[str, str]], source: Source) -> None:
    """What the query's text cannot tell: the time column's type, and a hidden name clash."""

    types = {name.lower(): kind.lower() for name, kind in columns}
    spec = source.spec
    kind = types.get(spec.time.lower())
    if kind is None:
        raise FatalError(f"{spec.source} has no column {spec.time}")
    if kind not in ("bigint", "int", "integer"):
        raise FatalError(f"{spec.time} is {kind}; incremental.time must be epoch milliseconds")
    if source.grouped_by_name and spec.bucket.lower() in types:
        raise FatalError(
            f"{spec.source} has its own column {spec.bucket}, and GROUP BY {spec.bucket} means "
            "that one; group by the window's expression instead"
        )


def merge_statement(
    table: str,
    audit: str,
    columns: Sequence[str],
    key: Sequence[str],
    bucket: str,
    ranges: Sequence[Range],
) -> str:
    """Replace the rebuilt windows in one commit, removing keys they no longer have.

    The windows are named in ON so that only their files are rewritten. A WHEN NOT MATCHED BY
    SOURCE clause would say the same as the ``GONE`` rows, but it reads and rewrites every file.
    """

    names = [ident(c) for c in columns]
    keys = [ident(k) for k in key]

    def same(a: str, b: str) -> str:
        return " AND ".join(f"{a}.{k} IS NOT DISTINCT FROM {b}.{k}" for k in keys)

    chosen = ", ".join(names)
    updates = ", ".join(f"{n} = s.{n}" for n in names)
    values = ", ".join(f"s.{n}" for n in names)
    return (
        f"MERGE INTO {table} AS t USING (\n"
        f"SELECT {chosen}, false AS {GONE} FROM {audit}\nUNION ALL\n"
        f"SELECT {chosen}, true AS {GONE} FROM {table} o "
        f"WHERE {within(f'o.{ident(bucket)}', ranges)} "
        f"AND NOT EXISTS (SELECT 1 FROM {audit} a WHERE {same('a', 'o')})\n) AS s\n"
        f"ON {within(f't.{ident(bucket)}', ranges)} AND {same('t', 's')}\n"
        f"WHEN MATCHED AND s.{GONE} THEN DELETE\n"
        f"WHEN MATCHED THEN UPDATE SET {updates}\n"
        f"WHEN NOT MATCHED AND NOT s.{GONE} THEN INSERT ({chosen}) VALUES ({values})"
    )
