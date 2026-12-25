"""Build the comparison queries and turn their single result rows into a report.

The user's SQL is placed inside our query verbatim; only the wrapper is ours. Every query
returns aggregates (counts, sums, numeric minimum and maximum), so no row leaves the warehouse.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from sqlglot import exp

from arsenal_core.errors import FatalError
from libra.engines import Column, Engine

NUMERIC_MARKERS = (
    "int",
    "decimal",
    "numeric",
    "double",
    "float",
    "real",
    "number",
    "fixed",
)
BEFORE = "libra_before"
AFTER = "libra_after"


COMPLEX_MARKERS = (
    "struct",
    "map",
    "array",
    "variant",
    "object",
    "[]",
    "union",
    "json",
    "row(",
    "super",
)


def is_complex(type_name: str) -> bool:
    lowered = type_name.lower()
    return any(marker in lowered for marker in COMPLEX_MARKERS)


def is_numeric(type_name: str) -> bool:
    """A scalar number. ``INTEGER[]`` or ``STRUCT(a INTEGER)`` names a number but is not one."""
    lowered = type_name.lower()
    if is_complex(lowered) or "interval" in lowered:
        return False
    return any(marker in lowered for marker in NUMERIC_MARKERS)


def family(type_name: str) -> str:
    """Types whose values can be compared with each other share a family."""
    if is_numeric(type_name):
        return "numeric"
    lowered = type_name.lower()
    if is_complex(lowered):
        return lowered.split("(")[0].strip()
    if any(marker in lowered for marker in ("char", "string", "text")):
        return "string"
    if "timestamp" in lowered or "datetime" in lowered:
        # TIMESTAMP WITH TIME ZONE, TIMESTAMP_NTZ, TIMESTAMP_LTZ, TIMESTAMPTZ, DATETIME
        return "timestamp"
    if lowered.startswith("bool"):
        return "boolean"
    return lowered.split("(")[0].strip()


def plain(value: Any) -> Any:
    """Driver values as JSON-friendly numbers; NaN and infinity become their names."""
    if isinstance(value, Decimal):
        if not value.is_finite():
            return str(float(value))
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, float) and not math.isfinite(value):
        # JSON has no NaN or Infinity; a bare NaN would make the report unreadable to parsers.
        return str(value)
    return value


@dataclass(frozen=True)
class Query:
    """One side's SQL, already checked, with an optional filter applied to its result."""

    sql: str
    where: str | None = None

    def body(self) -> str:
        if self.where is None:
            return self.sql
        return f"SELECT * FROM (\n{self.sql}\n) libra_scope WHERE {self.where}"


@dataclass
class Side:
    rows: int
    null_keys: int = 0
    duplicate_keys: int = 0
    columns: dict[str, dict[str, Any]] = field(default_factory=dict[str, dict[str, Any]])


@dataclass
class Report:
    engine: str
    verified: bool
    before_label: str
    after_label: str
    key: list[str]
    before: Side
    after: Side
    schema: dict[str, Any]
    keys: dict[str, int] | None = None
    changes: dict[str, Any] | None = None
    likely_causes: dict[str, Any] | None = None
    contract: dict[str, Any] | None = None

    def columns(self, side: Side) -> list[Column]:
        return [Column(name, str(stats["type"])) for name, stats in side.columns.items()]

    def metrics(self) -> dict[str, float]:
        """Flat numbers that --fail-on conditions refer to."""
        values: dict[str, float] = {
            "rows_before": self.before.rows,
            "rows_after": self.after.rows,
            "rows_delta": self.after.rows - self.before.rows,
            "null_keys_before": self.before.null_keys,
            "null_keys": self.after.null_keys,
            "dup_keys_before": self.before.duplicate_keys,
            "dup_keys": self.after.duplicate_keys,
            "columns_added": len(self.schema["added"]),
            "columns_removed": len(self.schema["removed"]),
            "columns_retyped": len(self.schema["retyped"]),
        }
        if self.keys is not None:
            values.update({k: float(v) for k, v in self.keys.items()})
        if self.changes is not None:
            values["changed_rows"] = self.changes["changed_rows"]
        if self.contract is not None:
            values["contract_broken"] = len(self.contract["broken"])
            values["contract_failing"] = (
                self.contract["after"]["total"] - self.contract["after"]["passed"]
            )
        return values


class Builder:
    """Quotes identifiers for one dialect and assembles the comparison SQL."""

    def __init__(self, dialect: str, before: Query, after: Query) -> None:
        self.dialect = dialect
        self._ctes = f"WITH {BEFORE} AS (\n{before.body()}\n), {AFTER} AS (\n{after.body()}\n)"

    def q(self, name: str) -> str:
        return exp.to_identifier(name, quoted=True).sql(dialect=self.dialect)

    def double(self, expr: str) -> str:
        """CAST to a double; Redshift spells the type DOUBLE PRECISION."""
        kind = {"redshift": "DOUBLE PRECISION", "sqlite": "REAL"}.get(self.dialect, "DOUBLE")
        return f"CAST({expr} AS {kind})"

    def approx_distinct(self, expr: str) -> str:
        if self.dialect == "redshift":
            return f"APPROXIMATE COUNT(DISTINCT {expr})"
        if self.dialect in ("trino", "presto"):
            return f"APPROX_DISTINCT({expr})"
        if self.dialect == "sqlite":  # no approximate count; exact is cheap at SQLite sizes
            return f"COUNT(DISTINCT {expr})"
        return f"APPROX_COUNT_DISTINCT({expr})"

    def differs(self, a: str, b: str) -> str:
        """True when two values differ, a NULL and a value counting as different."""
        if self.dialect == "redshift":  # no IS DISTINCT FROM
            return f"NOT COALESCE({a} = {b} OR ({a} IS NULL AND {b} IS NULL), FALSE)"
        return f"{a} IS DISTINCT FROM {b}"

    def wrap(self, select: str) -> str:
        return f"{self._ctes}\n{select}"

    def profile(self, table: str, columns: Sequence[Column], key: Sequence[str]) -> str:
        fields = ["COUNT(*) AS n"]
        for i, column in enumerate(columns):
            c = self.q(column.name)
            fields.append(f"COUNT(*) - COUNT({c}) AS null_{i}")
            if not is_complex(column.type):
                fields.append(f"{self.approx_distinct(c)} AS distinct_{i}")
            if is_numeric(column.type):
                fields.append(f"SUM({self.double(c)}) AS sum_{i}")
                fields.append(f"MIN({self.double(c)}) AS min_{i}")
                fields.append(f"MAX({self.double(c)}) AS max_{i}")
        select = f"SELECT {', '.join(fields)} FROM {table}"
        if key:
            any_null = " OR ".join(f"{self.q(k)} IS NULL" for k in key)
            fields_k = ", ".join(self.q(k) for k in key)
            select = (
                f"SELECT p.*, k.null_keys, k.duplicate_keys FROM ({select}) p CROSS JOIN ("
                f"SELECT SUM(CASE WHEN {any_null} THEN 1 ELSE 0 END) AS null_keys, "
                f"COUNT(*) - SUM(CASE WHEN {any_null} THEN 1 ELSE 0 END) - ("
                f"SELECT COUNT(*) FROM (SELECT {fields_k} FROM {table} "
                f"WHERE NOT ({any_null}) GROUP BY {fields_k}) g) AS duplicate_keys "
                f"FROM {table}) k"
            )
        return self.wrap(select)

    def _grouped(self, table: str, key: Sequence[str]) -> str:
        cols = ", ".join(f"{self.q(k)} AS k{i}" for i, k in enumerate(key))
        group = ", ".join(self.q(k) for k in key)
        not_null = " AND ".join(f"{self.q(k)} IS NOT NULL" for k in key)
        return f"SELECT {cols}, COUNT(*) AS n FROM {table} WHERE {not_null} GROUP BY {group}"

    def keys(self, key: Sequence[str]) -> str:
        on = " AND ".join(f"b.k{i} = a.k{i}" for i in range(len(key)))
        return self.wrap(
            "SELECT "
            "SUM(CASE WHEN a.k0 IS NULL THEN 1 ELSE 0 END) AS only_before, "
            "SUM(CASE WHEN b.k0 IS NULL THEN 1 ELSE 0 END) AS only_after, "
            "SUM(CASE WHEN a.k0 IS NOT NULL AND b.k0 IS NOT NULL THEN 1 ELSE 0 END) AS in_both "
            f"FROM ({self._grouped(BEFORE, key)}) b "
            f"FULL OUTER JOIN ({self._grouped(AFTER, key)}) a ON {on}"
        )

    def new_rows(self, key: Sequence[str], columns: Sequence[str]) -> str:
        """Rows of AFTER whose key BEFORE does not have, and how many fill each column."""

        same = " AND ".join(f"b.{self.q(k)} = a.{self.q(k)}" for k in key)
        filled = ", ".join(f"COUNT(a.{self.q(c)}) AS filled_{i}" for i, c in enumerate(columns))
        return self.wrap(
            f"SELECT COUNT(*) AS n, {filled} FROM {AFTER} a "
            f"WHERE NOT EXISTS (SELECT 1 FROM {BEFORE} b WHERE {same})"
        )

    def changes(self, key: Sequence[str], compared: Sequence[str]) -> str:
        """Per-column change counts over keys that occur exactly once on both sides."""

        def unique(table: str, alias: str) -> str:
            on = " AND ".join(f"t.{self.q(k)} = g.k{i}" for i, k in enumerate(key))
            grouped = self._grouped(table, key)
            return f"(SELECT t.* FROM {table} t JOIN ({grouped}) g ON {on} WHERE g.n = 1) {alias}"

        on = " AND ".join(f"b.{self.q(k)} = a.{self.q(k)}" for k in key)
        differs = [self.differs(f"b.{self.q(c)}", f"a.{self.q(c)}") for c in compared]
        fields = ["COUNT(*) AS compared"]
        fields += [
            f"SUM(CASE WHEN {d} THEN 1 ELSE 0 END) AS changed_{i}" for i, d in enumerate(differs)
        ]
        any_change = " OR ".join(differs) if differs else "1 = 0"
        fields.append(f"SUM(CASE WHEN {any_change} THEN 1 ELSE 0 END) AS changed_rows")
        return self.wrap(
            f"SELECT {', '.join(fields)} "
            f"FROM {unique(BEFORE, 'b')} JOIN {unique(AFTER, 'a')} ON {on}"
        )


def _one(engine: Engine, sql: str) -> list[Any]:
    rows = engine.rows(sql)
    if len(rows) != 1:
        raise FatalError(f"expected one result row, got {len(rows)}")
    return [plain(v) for v in rows[0]]


def _side(row: Sequence[Any], columns: Sequence[Column], has_key: bool) -> Side:
    values = list(row)
    side = Side(rows=int(values.pop(0) or 0))
    for column in columns:
        stats: dict[str, Any] = {"type": column.type, "nulls": values.pop(0)}
        if not is_complex(column.type):
            stats["distinct_approx"] = values.pop(0)
        if is_numeric(column.type):
            stats.update(sum=values.pop(0), min=values.pop(0), max=values.pop(0))
        side.columns[column.name] = stats
    if has_key:
        side.null_keys = int(values.pop(0) or 0)
        side.duplicate_keys = int(values.pop(0) or 0)
    return side


def schema_diff(before: Sequence[Column], after: Sequence[Column]) -> dict[str, Any]:
    old = {c.name: c.type for c in before}
    new = {c.name: c.type for c in after}
    return {
        "added": [{"name": n, "type": t} for n, t in new.items() if n not in old],
        "removed": [{"name": n, "type": t} for n, t in old.items() if n not in new],
        "retyped": [
            {"name": n, "before": old[n], "after": t}
            for n, t in new.items()
            if n in old and old[n] != t
        ],
    }


def resolve(name: str, columns: Sequence[Column], label: str) -> str:
    """The result's own spelling of ``name``: an exact match, else a unique case-insensitive one.

    Snowflake returns unquoted names in upper case, so ``--key order_id`` must find ORDER_ID.
    """
    names = [c.name for c in columns]
    if name in names:
        return name
    folded = [n for n in names if n.lower() == name.lower()]
    if len(folded) == 1:
        return folded[0]
    raise FatalError(f"key column {name} is not in the {label} result")


def run(
    engine: Engine,
    before: Query,
    after: Query,
    key: Sequence[str],
    labels: tuple[str, str],
) -> Report:
    before_cols = engine.columns(before.body())
    after_cols = engine.columns(after.body())
    key = [resolve(k, before_cols, "before") for k in key]
    for k in key:
        resolve(k, after_cols, "after")
    builder = Builder(engine.dialect, before, after)
    has_key = bool(key)
    report = Report(
        engine=getattr(engine, "label", engine.dialect),
        verified=engine.verified,
        before_label=labels[0],
        after_label=labels[1],
        key=list(key),
        before=_side(_one(engine, builder.profile(BEFORE, before_cols, key)), before_cols, has_key),
        after=_side(_one(engine, builder.profile(AFTER, after_cols, key)), after_cols, has_key),
        schema=schema_diff(before_cols, after_cols),
    )
    if not key:
        return report
    keys = _one(engine, builder.keys(key))
    report.keys = dict(
        zip(("only_before", "only_after", "in_both"), (int(v or 0) for v in keys), strict=True)
    )
    old_types = {c.name: family(c.type) for c in before_cols}
    compared = [
        c.name for c in after_cols if c.name not in key and old_types.get(c.name) == family(c.type)
    ]
    changed = _one(engine, builder.changes(key, compared))
    report.changes = {
        "compared_keys": int(changed[0] or 0),
        "changed_rows": int(changed[-1] or 0),
        "columns": {name: int(v or 0) for name, v in zip(compared, changed[1:-1], strict=True)},
        "not_compared": sorted(
            c.name
            for c in after_cols
            if c.name not in key and c.name in old_types and c.name not in compared
        ),
    }
    return report
