"""Read the data sources registered with fons (https://github.com/Meerkatia/fons).

fons keeps named sources in ``sources.yaml`` (format: fons ``docs/sources-yaml.md``):
a global file and a project file ``.fons/sources.yaml`` whose names win. A source
added once with ``fons add shop postgres://...`` can then be named in de-arsenal
specs and options instead of repeating its connection string.

A source may carry a fons ``policy`` (allowed tables, masked columns, row caps). de-arsenal
cannot apply one when its tools connect to the database themselves and move whole tables, so
:func:`get_source` refuses a source whose policy limits tables or masks columns instead of
reading around it. Snowflake, Spark and Iceberg sources (``FONS_BINARY_KINDS``) are read through
the fons binary itself (libra), which applies the policy, so they are not refused for one. A project
file cannot drop a policy the global file sets.

The file holds locations, never secrets: ``${VAR}`` is read from the environment when
a source is used (:meth:`FonsSource.dsn`), not when the file is loaded, so loading
sources for validation needs no credentials.
"""

import os
import re
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, cast
from urllib.parse import parse_qsl, unquote, urlsplit

import yaml

from arsenal_core.errors import FatalError, MissingEnvError
from arsenal_core.yaml_io import yaml_error_summary

VERSION = 1
# Kinds DuckDB attaches, and remote kinds that run each query themselves.
LOCAL_DATABASE_KINDS = ("postgres", "mysql", "sqlite", "duckdb")
REMOTE_KINDS = ("redshift", "trino", "presto")
DATABASE_KINDS = LOCAL_DATABASE_KINDS + REMOTE_KINDS
# Kinds fons reaches through its own plugins (fons-snowflake, fons-spark): de-arsenal runs
# their queries through the fons binary, never with a driver of its own.
PLUGIN_KINDS = ("snowflake", "spark")
# Kinds read only through the fons binary, which applies the source's policy itself: the
# plugin kinds, and Iceberg REST catalogs, which fons attaches in its own DuckDB.
FONS_BINARY_KINDS = PLUGIN_KINDS + ("iceberg",)
KINDS = ("files",) + DATABASE_KINDS + FONS_BINARY_KINDS

_NAME = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
_ENV = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


@dataclass(frozen=True)
class FonsSource:
    name: str
    kind: str
    url: str
    path: Path  # the sources.yaml it came from
    policy: tuple[str, ...] = ()  # the policy rules de-arsenal cannot apply (allow, deny, mask)

    def dsn(self) -> str:
        """The connection string with ``${VAR}`` filled in, in the form each driver reads.

        postgres: the URL as is (libpq and DuckDB both read it). mysql: the key=value
        form of the DuckDB mysql extension. sqlite and duckdb: the file path.
        redshift, trino and presto: the URL as is (see :meth:`connect_args`).
        """
        url = _expand(self.url)
        if self.kind == "mysql":
            return _mysql_dsn(url)
        if self.kind == "sqlite":
            return url.removeprefix("sqlite:")
        return url

    def connect_args(self) -> dict[str, Any]:
        """Keyword arguments for the Python driver of a remote kind, ``${VAR}`` filled in.

        redshift: ``redshift_connector.connect``. trino: ``trino.dbapi.connect``.
        presto: ``prestodb.dbapi.connect``. Same URL rules as fons: ``trino://`` and
        ``presto://`` mean https on port 443, ``trino+http://`` plain http on 8080, and
        the path is ``/catalog/schema``.
        """
        if self.kind not in REMOTE_KINDS:
            raise FatalError(f"fons source {self.name!r} is {self.kind}, not a remote kind")
        return _remote_args(self.name, self.kind, _expand(self.url))


def global_path() -> Path:
    """``$FONS_HOME/sources.yaml``, else ``$XDG_CONFIG_HOME/fons``, else ``~/.config/fons``."""
    if home := os.environ.get("FONS_HOME"):
        return Path(home) / "sources.yaml"
    base = os.environ.get("XDG_CONFIG_HOME") or str(Path.home() / ".config")
    return Path(base) / "fons" / "sources.yaml"


def project_path(cwd: Path | None = None) -> Path:
    return (cwd or Path.cwd()) / ".fons" / "sources.yaml"


def load_sources(cwd: Path | None = None) -> dict[str, FonsSource]:
    """All sources by name; a project source replaces a global one of the same name."""
    sources = _read(global_path())
    for name, source in _read(project_path(cwd)).items():
        # A project file sits in a repository others can write to: it may move a source,
        # but the global file's policy stays with it (as in fons).
        if name in sources and sources[name].policy:
            rules = tuple(sorted(set(source.policy) | set(sources[name].policy)))
            source = replace(source, policy=rules)
        sources[name] = source
    return sources


def get_source(name: str, *, kinds: tuple[str, ...] = KINDS, cwd: Path | None = None) -> FonsSource:
    """One source by name, refused unless its kind is one of ``kinds``."""
    sources = load_sources(cwd)
    source = sources.get(name)
    if source is None:
        known = ", ".join(sorted(sources)) or "none registered"
        raise FatalError(
            f"no fons source named {name!r} (known: {known}). "
            f"Add it with: fons add {name} <location>"
        )
    if source.kind not in KINDS:
        raise FatalError(
            f"fons source {name!r} has kind {source.kind!r}, which this de-arsenal does not "
            "know; update de-arsenal"
        )
    if source.kind not in kinds:
        raise FatalError(
            f"fons source {name!r} is {source.kind}; this needs one of: {', '.join(kinds)}"
        )
    if source.policy and source.kind not in FONS_BINARY_KINDS:
        raise FatalError(
            f"fons source {name!r} has a policy ({', '.join(source.policy)}) that de-arsenal "
            "cannot apply, because it connects to the database itself. Read it through fons "
            f"(fons pull ... --on {name} / fons sql), or register a separate source for "
            "pipelines with its own database account: fons add <name> <location>"
        )
    return source


def _read(path: Path) -> dict[str, FonsSource]:
    if not path.is_file():
        return {}
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as e:
        raise FatalError(f"{path}: {yaml_error_summary(e)}") from e
    if data is None:
        return {}
    if not isinstance(data, dict):
        raise FatalError(f"{path}: expected a mapping with version and sources")
    doc = cast(dict[str, Any], data)
    if doc.get("version") != VERSION:
        raise FatalError(
            f"{path}: sources.yaml version {doc.get('version')!r} is not supported "
            f"(this de-arsenal reads version {VERSION}); update de-arsenal or fons"
        )
    raw: object = doc.get("sources") or {}
    if not isinstance(raw, dict):
        raise FatalError(f"{path}: sources must be a mapping of name to source")
    out: dict[str, FonsSource] = {}
    for name, entry in cast(dict[Any, Any], raw).items():
        if not isinstance(name, str) or not _NAME.match(name):
            raise FatalError(f"{path}: source name {name!r} must match {_NAME.pattern}")
        if not isinstance(entry, dict):
            raise FatalError(f"{path}: source {name!r} must have kind and url")
        fields = cast(dict[str, Any], entry)
        kind, url = fields.get("kind"), fields.get("url")
        if not isinstance(kind, str) or not kind:
            raise FatalError(f"{path}: source {name!r} needs a kind")
        # A kind this release does not know (a newer fons added it) is kept, so the other
        # sources still load; get_source refuses it when it is used.
        if not isinstance(url, str) or not url:
            raise FatalError(f"{path}: source {name!r} needs a url")
        out[name] = FonsSource(
            name=name, kind=kind, url=url, path=path, policy=_policy_rules(path, name, fields)
        )
    return out


def _policy_rules(path: Path, name: str, fields: dict[str, Any]) -> tuple[str, ...]:
    """The rules of a source's policy that limit what may be read (allow, deny, mask)."""
    policy = fields.get("policy")
    if policy is None:
        return ()
    if not isinstance(policy, dict):
        raise FatalError(f"{path}: source {name!r}: policy must be a mapping")
    rules = cast(dict[str, Any], policy)
    return tuple(key for key in ("allow", "deny", "mask") if rules.get(key))


def _expand(value: str) -> str:
    def repl(match: re.Match[str]) -> str:
        resolved = os.environ.get(match.group(1))
        if resolved is None:
            raise MissingEnvError(match.group(1))
        return resolved

    return _ENV.sub(repl, value)


def _mysql_dsn(url: str) -> str:
    parts = urlsplit(url)
    fields = {
        "host": parts.hostname,
        "port": str(parts.port) if parts.port else None,
        "user": unquote(parts.username) if parts.username else None,
        "passwd": unquote(parts.password) if parts.password else None,
        "database": parts.path.lstrip("/") or None,
    }
    return " ".join(f"{k}={v}" for k, v in fields.items() if v)


def _remote_args(name: str, kind: str, url: str) -> dict[str, Any]:
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError as e:
        raise FatalError(f"fons source {name!r}: the URL does not parse") from e
    user = unquote(parts.username) if parts.username else None
    password = unquote(parts.password) if parts.password else None
    if not parts.hostname or not user:
        raise FatalError(f"fons source {name!r}: the URL needs a user and a host")
    query = dict(parse_qsl(parts.query))
    if kind == "redshift":
        if parts.scheme != "redshift":
            raise FatalError(f"fons source {name!r}: a redshift URL starts with redshift://")
        args: dict[str, Any] = {
            "host": parts.hostname,
            "port": port or 5439,
            "database": parts.path.lstrip("/"),
            "user": user,
            "password": password or "",
        }
        if query.get("sslmode") == "disable":
            args["ssl"] = False
        return args
    if parts.scheme in (kind, f"{kind}+https"):
        scheme = "https"
    elif parts.scheme == f"{kind}+http":
        scheme = "http"
    else:
        raise FatalError(
            f"fons source {name!r}: a {kind} URL starts with {kind}:// or {kind}+http://"
        )
    path = [p for p in parts.path.split("/") if p]
    args = {
        "host": parts.hostname,
        "port": port or (443 if scheme == "https" else 8080),
        "user": user,
        "http_scheme": scheme,
        "catalog": path[0] if path else None,
        "schema": path[1] if len(path) > 1 else None,
    }
    if password:
        args["password"] = password
    return args
