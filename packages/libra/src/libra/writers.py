"""Engines that `libra publish` may write with. `libra diff` never uses these."""

from __future__ import annotations

import importlib
import logging
import os
from typing import Any, Protocol

import duckdb

from arsenal_core.errors import FatalError
from libra.engines import Column, DuckDBEngine, Engine, wrap_error


class Writer(Engine, Protocol):
    def execute(self, sql: str) -> None: ...

    def exists(self, table: str) -> bool: ...

    def snapshot(self, table: str) -> str | None:
        """The table's current version, or None when the format keeps none."""
        ...

    def drop(self, table: str) -> None:
        """Remove a table and its files. A table that is not there is fine."""
        ...


class DuckDBWriter(DuckDBEngine):
    """A DuckDB file, opened for writing."""

    def __init__(self, database: str) -> None:
        try:
            self._db = duckdb.connect(database)
        except duckdb.Error as e:
            raise wrap_error(e) from e

    def execute(self, sql: str) -> None:
        self.rows(sql)

    def exists(self, table: str) -> bool:
        try:
            self._db.execute(f"SELECT 1 FROM {table} LIMIT 0")
        except duckdb.CatalogException:
            return False
        except duckdb.Error as e:
            raise wrap_error(e) from e
        return True

    def snapshot(self, table: str) -> str | None:
        del table
        return None

    def drop(self, table: str) -> None:
        self.execute(f"DROP TABLE IF EXISTS {table}")


class SparkWriter:
    """Spark over Spark Connect (``sc://host:15002``), writing Iceberg or Delta tables."""

    dialect = "spark"
    label = "spark"
    verified = True  # Spark 4.0.1 + Iceberg 1.10.1 in the streaming lab, 2026-12-25

    def __init__(self, remote: str | None, session: Any = None) -> None:
        if session is None:
            remote = remote or os.environ.get("SPARK_REMOTE")
            if not remote:
                raise FatalError(
                    "spark needs engine.remote or SPARK_REMOTE, e.g. sc://localhost:15002"
                )
            try:
                sql: Any = importlib.import_module("pyspark.sql")
                # The client also logs every error, with the server's stack trace, to stderr.
                logging.getLogger("SQLQueryContextLogger").setLevel(logging.CRITICAL + 1)
                session = sql.SparkSession.builder.remote(remote).getOrCreate()
            except ImportError as e:
                raise FatalError("this engine needs: pip install 'de-libra[spark]'") from e
            except Exception as e:
                # The remote may carry a token; the client's message is not repeated.
                raise FatalError(f"cannot connect to Spark: {type(e).__name__}") from e
        self._spark = session

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        try:
            return [tuple(row) for row in self._spark.sql(sql).collect()]
        except Exception as e:
            raise wrap_error(e) from e

    def columns(self, sql: str) -> list[Column]:
        try:
            fields = self._spark.sql(sql).schema.fields
        except Exception as e:
            raise wrap_error(e) from e
        return [Column(str(f.name), str(f.dataType.simpleString())) for f in fields]

    def execute(self, sql: str) -> None:
        self.rows(sql)

    def exists(self, table: str) -> bool:
        try:
            return bool(self._spark.catalog.tableExists(table))
        except Exception as e:
            raise wrap_error(e) from e

    def snapshot(self, table: str) -> str | None:
        try:
            found = self._spark.sql(
                f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'"
            ).collect()
        except Exception:
            return None  # not an Iceberg table
        return str(found[0][0]) if found else None

    def drop(self, table: str) -> None:
        try:
            self.execute(f"DROP TABLE IF EXISTS {table} PURGE")
        except FatalError:  # a catalog that does not delete files for its clients
            self.execute(f"DROP TABLE IF EXISTS {table}")

    def close(self) -> None:
        self._spark.stop()
