"""Tell whether a model could give another result than the one already published.

A query gives the same rows again when every table it reads has the same rows and columns, and
nothing in it depends on the moment it runs. Iceberg numbers each version of a table, so for a
model that reads only Iceberg tables this is known without reading any data. Whenever it is not
known, the model is built.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from sqlglot import exp
from sqlglot.errors import SqlglotError
from sqlglot.optimizer.scope import traverse_scope

from libra.incremental import SnapshotWriter, is_unstable, operations_since


@dataclass(frozen=True)
class Inputs:
    """The tables a query reads, by normalized name, with the SQL text that names each.

    ``complete`` is False when the query reads something that is not a plain table: files, a
    table function, a sample, or a chosen version, which a branch name can move.
    """

    tables: Mapping[str, str]
    complete: bool
    stable: bool


@dataclass(frozen=True)
class Seen:
    """Versions of the tables a model read, and a digest of their columns."""

    snapshots: dict[str, str]
    columns: str


@dataclass(frozen=True)
class Built:
    """What a model's current table was built from, from the ledger."""

    fingerprint: str
    seen: Seen
    table_snapshot: str


def table_name(table: exp.Table) -> str:
    return ".".join(part.name for part in table.parts).lower()


def same_table(one: str, other: str) -> bool:
    """Whether two names can mean one table, as ``seoul.trips`` and ``lab.seoul.trips`` can."""

    a, b = one.split("."), other.split(".")
    shared = min(len(a), len(b))
    return a[-shared:] == b[-shared:]


def find_inputs(query: exp.Query, dialect: str) -> Inputs:
    stable = not any(
        is_unstable(node) or isinstance(node, exp.TableSample) for node in query.walk()
    )
    everything = list(query.find_all(exp.Table))
    try:
        # Knows a CTE's name from a table's, also where one is defined in terms of the other.
        chosen = [s for scope in traverse_scope(query) for s in scope.selected_sources.values()]
    except SqlglotError:
        return Inputs({table_name(t): t.sql(dialect=dialect) for t in everything}, False, stable)
    tables = [source for _, source in chosen if isinstance(source, exp.Table)]
    complete = {id(node) for node, _ in chosen} >= {id(t) for t in everything}
    names: dict[str, str] = {}
    for table in tables:
        bare = isinstance(table.this, exp.Identifier)
        extra = {k for k, v in table.args.items() if v} - {"this", "db", "catalog", "alias"}
        complete = complete and bare and not extra
        plain = exp.Table(**{k: table.args.get(k) for k in ("this", "db", "catalog")})
        names[table_name(table)] = plain.sql(dialect=dialect)
    return Inputs(names, complete, stable)


def look(writer: Any, inputs: Inputs) -> Seen | None:
    """The versions the inputs have now. None when they cannot all be told."""

    if not (inputs.complete and inputs.stable and isinstance(writer, SnapshotWriter)):
        return None
    snapshots: dict[str, str] = {}
    columns: list[Any] = []
    for name, table in sorted(inputs.tables.items()):
        snapshot = writer.snapshot(table)
        if snapshot is None:
            return None  # a view, or a format without snapshots
        snapshots[name] = snapshot
        # Adding or renaming a column makes no snapshot.
        columns.append([(c.name, c.type) for c in writer.columns(f"SELECT * FROM {table}")])
    digest = hashlib.sha256(json.dumps(columns, ensure_ascii=False).encode()).hexdigest()
    return Seen(snapshots, digest)


def would_repeat(
    writer: SnapshotWriter,
    inputs: Inputs,
    last: Built | None,
    *,
    table: str,
    fingerprint: str | None,
    seen: Seen,
    table_now: str | None,
) -> bool:
    """Whether building the model now would only give the rows its table already has."""

    if last is None or table_now is None or last.fingerprint != fingerprint:
        return False
    if last.seen.columns != seen.columns or last.seen.snapshots.keys() != seen.snapshots.keys():
        return False
    pairs = [(table, last.table_snapshot, table_now)]
    pairs += [(inputs.tables[n], last.seen.snapshots[n], now) for n, now in seen.snapshots.items()]
    return all(_same_rows(writer, *pair) for pair in pairs)


def _same_rows(writer: SnapshotWriter, table: str, was: str, now: str) -> bool:
    if was == now:
        return True
    since = operations_since(writer.snapshots(table), was, now, need_start=False)
    return since is not None and set(since) <= {"replace"}  # only compacted


def linked(one: tuple[str, Sequence[str]], other: tuple[str, Sequence[str]]) -> bool:
    """Whether two models, each a table and what it reads, must keep the order they are listed in.

    Also when the earlier one reads what the later one writes: it is meant to read it as it was.
    """

    (table, reads), (table2, reads2) = one, other
    return (
        same_table(table, table2)
        or any(same_table(table, r) for r in reads2)
        or any(same_table(table2, r) for r in reads)
    )
