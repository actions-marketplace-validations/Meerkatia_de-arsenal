"""DuckDB standing in for Spark with Iceberg, which CI does not have."""

from __future__ import annotations

import copy
import re
from typing import Any

from libra.incremental import Snapshot
from libra.writers import DuckDBWriter


class SnapshotDuckDB(DuckDBWriter):
    """DuckDB with the parts of Iceberg that incremental models use: a snapshot is a copy."""

    def __init__(self, path: str) -> None:
        super().__init__(path)
        self.ran: list[str] = []
        self.held: list[str] = []
        super().rows("CREATE SEQUENCE IF NOT EXISTS ids START 100")
        super().rows("CREATE TABLE IF NOT EXISTS log (t TEXT, id BIGINT, parent BIGINT, op TEXT)")

    def commit(self, table: str, op: str) -> None:
        [(new,)] = super().rows("SELECT nextval('ids')")
        parent = self.snapshot(table)
        super().rows(f"INSERT INTO log VALUES ('{table}', {new}, {parent or 'NULL'}, '{op}')")
        super().rows(f"CREATE TABLE {table}__at_{new} AS SELECT * FROM {table}")

    def _translate(self, sql: str) -> str:
        sql = sql.replace("`", '"').replace(" USING iceberg", "")
        return re.sub(r"(\w+) VERSION AS OF (\d+)", r"\1__at_\2", sql)

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        self.ran.append(sql)
        found = super().rows(self._translate(sql))
        if made := re.match(r"CREATE OR REPLACE TABLE (\w+) USING", sql):
            self.commit(made[1], "overwrite")
        elif merged := re.match(r"MERGE INTO (\w+)", sql):
            self.commit(merged[1], "overwrite")
        return found

    def columns(self, sql: str) -> Any:
        return super().columns(self._translate(sql))

    def exists(self, table: str) -> bool:
        return super().exists(self._translate(table))

    def snapshot(self, table: str) -> str | None:
        # Not max(id): DuckDB 1.5.4 stops with an internal error when no row matches.
        found = super().rows(f"SELECT id FROM log WHERE t = '{table}' ORDER BY id DESC LIMIT 1")
        return str(found[0][0]) if found else None

    def snapshots(self, table: str) -> list[Snapshot]:
        found = super().rows(f"SELECT id, parent, op FROM log WHERE t = '{table}'")
        return [Snapshot(str(i), None if p is None else str(p), op) for i, p, op in found]

    def appended_windows(
        self, table: str, start: str, end: str, time: str, width: int
    ) -> list[int | None]:
        window = f"CAST(floor({time} / {width}) AS BIGINT) * {width}"
        new = f"SELECT * FROM {table}__at_{end} EXCEPT ALL SELECT * FROM {table}__at_{start}"
        return [r[0] for r in super().rows(f"SELECT DISTINCT {window} FROM ({new})")]

    def hold(self, name: str, sql: str) -> None:
        self.held.append(name)
        super().rows(self._translate(f"CREATE TEMP TABLE {name} AS {sql}"))

    def release(self) -> None:
        while self.held:
            super().rows(f"DROP TABLE IF EXISTS {self.held.pop()}")

    def sibling(self) -> SnapshotDuckDB:
        other = copy.copy(self)  # `ran` stays shared
        other._db = self._db.cursor()
        other.held = []
        return other
