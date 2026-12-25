"""Warehouse connections. Each engine runs a query and returns rows; nothing else crosses back."""

from __future__ import annotations

import importlib
import os
import shutil
import sqlite3
import subprocess
import tempfile
import warnings
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

import duckdb

from arsenal_core.errors import FatalError, MissingEnvError
from arsenal_core.fons import (
    DATABASE_KINDS,
    FONS_BINARY_KINDS,
    PLUGIN_KINDS,
    REMOTE_KINDS,
    FonsSource,
    get_source,
)
from arsenal_core.security import redact

DEFAULT_TIMEOUT_SECONDS = 600
USER_AGENT = "de-libra"


@dataclass(frozen=True)
class Column:
    name: str
    type: str


class Engine(Protocol):
    """What the comparison needs from a warehouse."""

    dialect: str
    verified: bool

    def rows(self, sql: str) -> list[tuple[Any, ...]]: ...

    def columns(self, sql: str) -> list[Column]: ...

    def close(self) -> None: ...


def _env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise MissingEnvError(name)
    return value


def _host(value: str) -> str:
    """Accept a hostname pasted with its scheme or a trailing slash."""
    return value.strip().removeprefix("https://").removeprefix("http://").rstrip("/")


def _optional(module: str, extra: str) -> Any:
    try:
        return importlib.import_module(module)
    except ImportError as e:
        raise FatalError(f"this engine needs: pip install 'de-libra[{extra}]'") from e


def wrap_error(error: Exception) -> FatalError:
    """A warehouse error, reduced to its message: connection strings never reach the output."""
    message = str(error).strip().splitlines()
    return FatalError(f"warehouse error: {message[0] if message else type(error).__name__}")


class DuckDBEngine:
    dialect = "duckdb"
    verified = True

    def __init__(self, database: str = ":memory:") -> None:
        try:
            self._db = duckdb.connect(database, read_only=database != ":memory:")
        except duckdb.Error as e:
            raise wrap_error(e) from e

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        try:
            return self._db.execute(sql).fetchall()
        except duckdb.Error as e:
            raise wrap_error(e) from e

    def columns(self, sql: str) -> list[Column]:
        return [Column(str(r[0]), str(r[1])) for r in self.rows(f"DESCRIBE ({sql})")]

    def close(self) -> None:
        self._db.close()


class SQLiteEngine:
    """A SQLite file (or a local copy of Cloudflare D1), queried in SQLite's own dialect.

    The file opens read-only (``mode=ro`` plus ``PRAGMA query_only``). SQLite keeps a type
    per value, not per column, so a column's type is the type of its first non-NULL value.
    """

    dialect = "sqlite"
    verified = True

    def __init__(self, database: str, timeout: int = DEFAULT_TIMEOUT_SECONDS) -> None:
        if not Path(database).is_file():
            raise FatalError(f"SQLite database not found: {database}")
        try:
            uri = Path(database).resolve().as_uri() + "?mode=ro"
            self._db = sqlite3.connect(uri, uri=True, timeout=timeout)
            self._db.execute("PRAGMA query_only = ON")
        except sqlite3.Error as e:
            raise wrap_error(e) from e

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        try:
            return [tuple(r) for r in self._db.execute(sql).fetchall()]
        except sqlite3.Error as e:
            raise wrap_error(e) from e

    def columns(self, sql: str) -> list[Column]:
        try:
            cursor = self._db.execute(f"SELECT * FROM ({sql}) libra_schema LIMIT 0")
        except sqlite3.Error as e:
            raise wrap_error(e) from e
        names = [str(d[0]) for d in cursor.description or []]
        if not names:
            return []
        probes = ", ".join(
            f"(SELECT typeof({_quote(n)}) FROM libra_schema WHERE {_quote(n)} IS NOT NULL LIMIT 1)"
            for n in names
        )
        (types,) = self.rows(f"WITH libra_schema AS ({sql}) SELECT {probes}")
        mapped = {"integer": "BIGINT", "real": "DOUBLE", "text": "VARCHAR", "blob": "BLOB"}
        return [
            Column(n, mapped.get(t or "", "VARCHAR")) for n, t in zip(names, types, strict=True)
        ]

    def close(self) -> None:
        self._db.close()


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


class _DbApiEngine:
    """Shared cursor handling for warehouses reached through a DB-API driver."""

    dialect = ""
    verified = False

    def __init__(self, connection: Any) -> None:
        self._conn = connection

    def _cursor(self) -> Any:
        return self._conn.cursor()

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        cursor = self._cursor()
        try:
            cursor.execute(sql)
            return [tuple(row) for row in cursor.fetchall()]
        except Exception as e:  # drivers raise their own hierarchies
            raise wrap_error(e) from e
        finally:
            cursor.close()

    def _described(self, sql: str) -> Sequence[Any]:
        cursor = self._cursor()
        try:
            cursor.execute(f"SELECT * FROM ({sql}) libra_schema LIMIT 0")
            cursor.fetchall()
            return list(cursor.description or [])
        except Exception as e:
            raise wrap_error(e) from e
        finally:
            cursor.close()

    def columns(self, sql: str) -> list[Column]:
        return [Column(str(d[0]), self._type_name(d[1])) for d in self._described(sql)]

    def _type_name(self, code: Any) -> str:
        return str(code)

    def close(self) -> None:
        self._conn.close()


class DatabricksEngine(_DbApiEngine):
    """Databricks SQL warehouse via databricks-sql-connector.

    Reads DATABRICKS_SERVER_HOSTNAME, DATABRICKS_HTTP_PATH and DATABRICKS_TOKEN.
    """

    dialect = "databricks"
    verified = True  # run against a Databricks Free Edition serverless warehouse, 2026-12-04

    def __init__(self, timeout: int = DEFAULT_TIMEOUT_SECONDS, connection: Any = None) -> None:
        if connection is None:
            sql = _optional("databricks.sql", "databricks")
            try:
                connection = sql.connect(
                    server_hostname=_host(_env("DATABRICKS_SERVER_HOSTNAME")),
                    http_path=_env("DATABRICKS_HTTP_PATH"),
                    access_token=_env("DATABRICKS_TOKEN"),
                    user_agent_entry=USER_AGENT,
                )
            except MissingEnvError:
                raise
            except Exception as e:
                raise wrap_error(e) from e
        super().__init__(connection)
        self.rows(f"SET STATEMENT_TIMEOUT = {int(timeout)}")


class SnowflakeEngine(_DbApiEngine):
    """Snowflake via snowflake-connector-python.

    Reads SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER and SNOWFLAKE_PASSWORD, and optionally
    SNOWFLAKE_WAREHOUSE, SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA and SNOWFLAKE_ROLE.
    """

    dialect = "snowflake"
    verified = True  # run against a Snowflake trial account (COMPUTE_WH), 2026-12-04
    OPTIONAL = ("warehouse", "database", "schema", "role")

    def __init__(self, timeout: int = DEFAULT_TIMEOUT_SECONDS, connection: Any = None) -> None:
        self._names: dict[int, str] = {}
        if connection is None:
            connector = _optional("snowflake.connector", "snowflake")
            settings = {
                key: os.environ[f"SNOWFLAKE_{key.upper()}"]
                for key in self.OPTIONAL
                if os.environ.get(f"SNOWFLAKE_{key.upper()}")
            }
            try:
                with warnings.catch_warnings():
                    # The driver warns about a session keep-alive default on every connect.
                    warnings.simplefilter("ignore", FutureWarning)
                    connection = connector.connect(
                        account=_env("SNOWFLAKE_ACCOUNT"),
                        user=_env("SNOWFLAKE_USER"),
                        password=_env("SNOWFLAKE_PASSWORD"),
                        application=USER_AGENT,
                        session_parameters={
                            "STATEMENT_TIMEOUT_IN_SECONDS": int(timeout),
                            "QUERY_TAG": USER_AGENT,
                        },
                        **settings,
                    )
            except MissingEnvError:
                raise
            except Exception as e:
                raise wrap_error(e) from e
            constants = importlib.import_module("snowflake.connector.constants")
            self._names = dict(getattr(constants, "FIELD_ID_TO_NAME", {}))
        super().__init__(connection)

    def _type_name(self, code: Any) -> str:
        return self._names.get(code, str(code)) if isinstance(code, int) else str(code)


# Postgres type OIDs Redshift reports in cursor.description, by name.
_REDSHIFT_TYPES = {
    16: "boolean",
    20: "bigint",
    21: "smallint",
    23: "integer",
    25: "text",
    700: "real",
    701: "double precision",
    1042: "char",
    1043: "varchar",
    1082: "date",
    1083: "time",
    1114: "timestamp",
    1184: "timestamptz",
    1700: "numeric",
    3802: "super",
    4000: "super",
}


class RedshiftEngine(_DbApiEngine):
    """Amazon Redshift via psycopg (Redshift speaks the Postgres protocol), from a fons
    ``redshift`` source.

    The session is READ ONLY: every statement runs in a ``BEGIN READ ONLY`` transaction,
    so Redshift refuses a write even if one slipped past the SQL check.
    """

    dialect = "redshift"
    verified = False  # driver and read-only session checked on Postgres; no live Redshift yet

    def __init__(self, args: dict[str, Any], timeout: int, connection: Any = None) -> None:
        if connection is None:
            psycopg = _optional("psycopg", "redshift")
            try:
                connection = psycopg.connect(
                    host=args["host"],
                    port=args["port"],
                    dbname=args["database"],
                    user=args["user"],
                    password=args["password"],
                    sslmode="disable" if args.get("ssl") is False else "require",
                    application_name=USER_AGENT,
                    options=f"-c statement_timeout={int(timeout) * 1000}",
                )
            except Exception as e:
                raise wrap_error(e) from e
            connection.read_only = True
        super().__init__(connection)

    def _type_name(self, code: Any) -> str:
        return _REDSHIFT_TYPES.get(code, str(code)) if isinstance(code, int) else str(code)

    def close(self) -> None:
        try:
            self._conn.rollback()
        finally:
            self._conn.close()


class TrinoEngine(_DbApiEngine):
    """Trino via the trino client, from a fons ``trino`` source (Hive, Iceberg, Delta catalogs).

    The Python client has no read-only transaction, so safety rests on libra running only
    the SELECTs it builds around one checked query. Use a read-only account as well.
    """

    dialect = "trino"
    verified = True  # run against trinodb/trino (tpch catalog) in CI, 2026-12-08
    module = "trino.dbapi"
    extra = "trino"

    def __init__(self, args: dict[str, Any], timeout: int, connection: Any = None) -> None:
        if connection is None:
            dbapi = _optional(self.module, self.extra)
            args = dict(args)
            password = args.pop("password", None)
            if password is not None:
                auth = importlib.import_module(self.module.split(".")[0] + ".auth")
                args["auth"] = auth.BasicAuthentication(args["user"], password)
            try:
                connection = dbapi.connect(
                    **args,
                    source=USER_AGENT,
                    session_properties={"query_max_run_time": f"{int(timeout)}s"},
                )
            except Exception as e:
                raise wrap_error(e) from e
        super().__init__(connection)


class PrestoEngine(TrinoEngine):
    """PrestoDB via presto-python-client, from a fons ``presto`` source."""

    dialect = "presto"
    verified = True  # run against prestodb/presto (tpch catalog) in CI, 2026-12-08
    module = "prestodb.dbapi"
    extra = "presto"


ENGINES = ("duckdb", "sqlite", "databricks", "snowflake")

# fons kind -> DuckDB extension that attaches it. duckdb files need none.
_FONS_EXTENSIONS = {"postgres": "postgres", "mysql": "mysql", "sqlite": "sqlite"}


class FonsEngine(DuckDBEngine):
    """A fons source (`fons add`), read through DuckDB.

    A duckdb file opens read-only. Postgres, MySQL and SQLite are attached read-only
    and made the default catalog, so `schema.table` in the SQL names their tables;
    both queries run in DuckDB, which pulls the rows it needs from the database.
    """

    def __init__(self, name: str, source: FonsSource | None = None) -> None:
        source = source or get_source(name, kinds=DATABASE_KINDS)
        if source.kind == "duckdb":
            super().__init__(source.dsn())
            return
        super().__init__(":memory:")
        extension = _FONS_EXTENSIONS[source.kind]
        raw = source.dsn()
        dsn = raw.replace("'", "''")
        try:
            self._db.execute(f"INSTALL {extension}")
            self._db.execute(f"LOAD {extension}")
            self._db.execute(f"ATTACH '{dsn}' AS fons_src (TYPE {extension}, READ_ONLY)")
            self._db.execute("USE fons_src")
        except duckdb.Error as e:
            self._db.close()
            # The driver may echo the connection string; it never reaches the output.
            raise FatalError(redact(str(wrap_error(e)), [raw])) from e
        self.verified = False  # not yet run against a live server through fons


# fons plugin kind -> the SQL dialect libra writes for it. An iceberg source runs in fons's
# own DuckDB.
_PLUGIN_DIALECTS = {"snowflake": "snowflake", "spark": "databricks", "iceberg": "duckdb"}


def _fons_command() -> list[str] | None:
    """How to run fons: the binary on PATH (fons.exe on Windows), or None when it is missing."""
    binary = shutil.which("fons")
    return [binary] if binary else None


class FonsCliEngine:
    """A fons snowflake, spark or iceberg source, queried through the fons binary.

    Each query is one ``fons pull --on <source> <sql> -o <file>.parquet``: the SQL runs inside
    Snowflake or Spark (Databricks) and only the result, the aggregates libra asks for, comes
    back as Parquet with real types, which DuckDB reads locally. No driver is installed here;
    connection, credentials, the read-only statement check and the source's policy stay
    with fons.

    An iceberg source (an Iceberg REST catalog) is local to fons: ``fons pull <sql>`` attaches
    it in fons's DuckDB and reads each table's current snapshot. The SQL names its tables
    ``<source>.<namespace>.<table>``, so name the source after the catalog the model's SQL uses
    (a Spark catalog ``lab`` and a fons source ``lab`` read the same SQL unchanged).
    """

    verified = True  # run against live Snowflake and Databricks serverless, 2026-12-09

    def __init__(self, source: FonsSource, timeout: int) -> None:
        command = _fons_command()
        if command is None:
            raise FatalError(
                f"fons source {source.name!r} is {source.kind}, which libra reads through the "
                "fons binary; install it: brew install Meerkatia/fons/fons"
            )
        self._fons = command
        self._name = source.name
        self._timeout = timeout
        self.dialect = _PLUGIN_DIALECTS[source.kind]
        # The report names the source's kind: a fons spark source is Spark (it writes the
        # databricks dialect), an iceberg source is fons's DuckDB over the catalog.
        self.label = {"spark": "spark", "iceberg": "duckdb (iceberg)"}.get(
            source.kind, self.dialect
        )
        self._on = ["--on", source.name] if source.kind in PLUGIN_KINDS else []
        # iceberg: run against Cloudflare R2 Data Catalog and the Iceberg REST fixture, 2026-12-24
        self._dir = tempfile.TemporaryDirectory(prefix="libra-fons-")
        self._runs = 0

    def _pull(self, sql: str) -> duckdb.DuckDBPyConnection:
        self._runs += 1
        out = Path(self._dir.name) / f"q{self._runs}.parquet"
        try:
            done = subprocess.run(
                [*self._fons, "pull", *self._on, sql, "-o", str(out)],
                capture_output=True,
                text=True,
                timeout=self._timeout,
                check=False,
            )
        except subprocess.TimeoutExpired as e:
            raise FatalError(f"fons did not answer within {self._timeout}s") from e
        if done.returncode != 0:
            # fons hides ${VAR} values in its own messages.
            lines = [ln for ln in done.stderr.strip().splitlines() if ln.strip()]
            message = lines[0].removeprefix("fons: ") if lines else f"exit {done.returncode}"
            raise FatalError(f"warehouse error: {message}")
        db = duckdb.connect()
        path = str(out).replace("'", "''")
        db.execute(f"CREATE VIEW result AS SELECT * FROM read_parquet('{path}')")
        return db

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        db = self._pull(sql)
        try:
            return db.execute("SELECT * FROM result").fetchall()
        finally:
            db.close()

    def columns(self, sql: str) -> list[Column]:
        db = self._pull(f"SELECT * FROM ({sql}) libra_schema LIMIT 0")
        try:
            return [Column(str(r[0]), str(r[1])) for r in db.execute("DESCRIBE result").fetchall()]
        finally:
            db.close()

    def close(self) -> None:
        self._dir.cleanup()


def connect(name: str, database: str | None, timeout: int, source: str | None = None) -> Engine:
    if source is not None:
        if name != "duckdb" or database is not None:
            raise FatalError("--source replaces --engine and --database; give it alone")
        return _fons_engine(source, timeout)
    if name == "duckdb":
        return DuckDBEngine(database or ":memory:")
    if name == "sqlite":
        if database is None:
            raise FatalError("--engine sqlite needs --database FILE")
        return SQLiteEngine(database, timeout)
    if database is not None:
        raise FatalError("--database applies to --engine duckdb and sqlite only")
    if name == "databricks":
        return DatabricksEngine(timeout)
    if name == "snowflake":
        return SnowflakeEngine(timeout)
    raise FatalError(f"unknown engine {name!r}; choose one of {', '.join(ENGINES)}")


def _fons_engine(name: str, timeout: int) -> Engine:
    """A fons source: Redshift, Trino, Presto, Snowflake and Spark run the comparison themselves;
    an Iceberg catalog runs it in fons."""
    source = get_source(name, kinds=DATABASE_KINDS + FONS_BINARY_KINDS)
    if source.kind in FONS_BINARY_KINDS:
        return FonsCliEngine(source, timeout)
    if source.kind not in REMOTE_KINDS:
        return FonsEngine(name, source)
    args = source.connect_args()
    secrets = [v for v in (args.get("password"), source.dsn()) if v]
    try:
        if source.kind == "redshift":
            return RedshiftEngine(args, timeout)
        if source.kind == "trino":
            return TrinoEngine(args, timeout)
        return PrestoEngine(args, timeout)
    except FatalError as e:
        raise FatalError(redact(str(e), secrets)) from e
