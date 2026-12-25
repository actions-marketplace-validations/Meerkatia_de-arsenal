"""Pydantic YAML models for Hasta REST microbatch and future outbox streams."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated, Any, Literal, cast

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from arsenal_core.spec.models import (
    ContractSpec,
    DuckDBSinkSpec,
    IcebergSinkSpec,
    ParquetSinkSpec,
    PostgresSinkSpec,
    ValidateSpec,
)
from hasta.model import BatchLimits


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class RestPollCursorSpec(_Frozen):
    request_param: str
    response_path: str
    event_id_path: str
    on_null: Literal["end", "last_event_id"] = Field(
        default="end",
        description=(
            "What a null/empty next cursor means. `end`: the stream is finished for good. "
            "`last_event_id`: caught up — keep polling, asking for events after the last "
            "event id seen (the API must accept that id as the cursor)."
        ),
    )


class RestPollSourceSpec(_Frozen):
    type: Literal["rest_poll"]
    url: str
    headers: dict[str, str] = Field(default_factory=dict)
    cursor: RestPollCursorSpec
    record_path: str | None = "data"
    limit_param: str | None = None


_KAFKA_SECRET_MARKERS = ("password", "secret", "token")
# Set by the source itself: a user value would break offset ownership or replay.
_KAFKA_RESERVED = frozenset(
    {
        "bootstrap.servers",
        "group.id",
        "enable.auto.commit",
        "enable.auto.offset.store",
        "enable.partition.eof",
        "auto.offset.reset",
        "isolation.level",
        "sasl.username",
        "sasl.password",
    }
)


class KafkaSourceSpec(_Frozen):
    """A Kafka (or Redpanda) topic read in microbatches.

    Hasta owns the offsets: they live in its checkpoint, never in a consumer
    group, so a batch and its offsets commit together and a crashed batch is
    re-read over exactly the same offset range.
    """

    type: Literal["kafka"]
    bootstrap_servers: str = Field(min_length=1)
    topic: str = Field(min_length=1)
    start: Literal["earliest", "latest"] = Field(
        default="earliest",
        description=(
            "Where a stream with no checkpoint begins. `latest` pins the current end "
            "offsets on the first poll, so only later messages are read."
        ),
    )
    value_format: Literal["json", "raw"] = Field(
        default="json",
        description=(
            "`json`: each value is a JSON object whose fields become columns. "
            "`raw`: the value is kept as text in a `value` column."
        ),
    )
    on_bad_message: Literal["fail", "quarantine"] = Field(
        default="fail",
        description=(
            "What to do with a `json` message that is not a JSON object, or that breaks the "
            "contract's column types or nullability. `fail` stops the stream at that offset. "
            "`quarantine` keeps the message and the reason in the DLQ, loads the rest of the "
            "batch and moves on; `hasta status` alerts until the DLQ file is removed."
        ),
    )
    properties: dict[str, str] = Field(
        default_factory=dict,
        description="Extra librdkafka settings, such as security.protocol. No secrets.",
    )
    sasl_username_env: str | None = None
    sasl_password_env: str | None = None

    @field_validator("properties")
    @classmethod
    def _properties_hold_no_secrets(cls, value: dict[str, str]) -> dict[str, str]:
        for key in value:
            lowered = key.lower()
            if key in _KAFKA_RESERVED:
                raise ValueError(f"kafka property {key!r} is set by Hasta")
            if any(marker in lowered for marker in _KAFKA_SECRET_MARKERS):
                raise ValueError(
                    f"kafka property {key!r} looks like a secret; use sasl_password_env"
                )
        return value

    @model_validator(mode="after")
    def _sasl_envs_come_together(self) -> KafkaSourceSpec:
        if (self.sasl_username_env is None) != (self.sasl_password_env is None):
            raise ValueError("set both sasl_username_env and sasl_password_env, or neither")
        return self

    @model_validator(mode="after")
    def _raw_values_are_never_bad(self) -> KafkaSourceSpec:
        if self.value_format == "raw" and self.on_bad_message == "quarantine":
            raise ValueError("on_bad_message: quarantine needs value_format: json")
        return self


class DatabaseOutboxSourceSpec(_Frozen):
    """Postgres append-only outbox declaration for CDC current-state apply."""

    type: Literal["database_outbox"]
    dialect: Literal["postgres"]
    dsn_env: str
    table: str
    sequence_column: str = "sequence"
    event_id_column: str = "event_id"
    operation_column: str = "op"
    key_column: str | None = None
    key_columns: list[str] = Field(default_factory=list)
    payload_column: str = "payload"
    occurred_at_column: str = "occurred_at"
    schema_version_column: str | None = "schema_version"

    @field_validator(
        "table",
        "sequence_column",
        "event_id_column",
        "operation_column",
        "key_column",
        "payload_column",
        "occurred_at_column",
        "schema_version_column",
    )
    @classmethod
    def _identifier_is_non_empty(cls, value: str | None) -> str | None:
        if value is not None and (not value or any(not part for part in value.split("."))):
            raise ValueError("SQL identifiers must be non-empty dot-separated names")
        return value

    @field_validator("key_columns")
    @classmethod
    def _key_columns_are_non_empty_and_unique(cls, value: list[str]) -> list[str]:
        if any(not item for item in value) or len(set(value)) != len(value):
            raise ValueError("key_columns must contain unique non-empty names")
        return value

    @model_validator(mode="after")
    def _exactly_one_key_encoding(self) -> DatabaseOutboxSourceSpec:
        if bool(self.key_column) == bool(self.key_columns):
            raise ValueError("database_outbox requires exactly one of key_column or key_columns")
        return self


class TableCursorSourceSpec(_Frozen):
    """Validated declaration of a deliberately limited table-cursor snapshot.

    The v1 runner does not treat a table cursor as CDC: it has no way to
    observe hard deletes.  Keeping this model strict prevents a future source
    implementation from silently accepting unsafe timestamp scans.
    """

    type: Literal["database_table_cursor"]
    dialect: Literal["postgres"]
    dsn_env: str
    table: str
    cursor_column: str
    primary_key: list[str] = Field(min_length=1)
    cursor_timezone: str
    cursor_immutable_or_monotonic: bool

    @field_validator("table", "cursor_column")
    @classmethod
    def _table_cursor_identifier_is_non_empty(cls, value: str) -> str:
        if not value or any(not part for part in value.split(".")):
            raise ValueError("SQL identifiers must be non-empty dot-separated names")
        return value

    @field_validator("primary_key")
    @classmethod
    def _table_cursor_primary_key_is_tie_breaker(cls, value: list[str]) -> list[str]:
        if any(not item for item in value) or len(set(value)) != len(value):
            raise ValueError("primary_key must contain unique non-empty names for timestamp ties")
        return value

    @model_validator(mode="after")
    def _table_cursor_safety_contract(self) -> TableCursorSourceSpec:
        if self.cursor_timezone != "UTC":
            raise ValueError("database_table_cursor cursor_timezone must be UTC")
        if not self.cursor_immutable_or_monotonic:
            raise ValueError(
                "database_table_cursor cursor_column must be immutable or monotonically increasing"
            )
        import warnings

        warnings.warn(
            "database_table_cursor cannot observe hard deletes; "
            "use database_outbox when deletes matter",
            UserWarning,
            stacklevel=2,
        )
        return self


StreamSourceSpec = Annotated[
    RestPollSourceSpec | KafkaSourceSpec | DatabaseOutboxSourceSpec | TableCursorSourceSpec,
    Field(discriminator="type"),
]


class BatchSpec(_Frozen):
    max_records: int = Field(default=10_000, gt=0)
    max_bytes: int = Field(default=64 * 1024 * 1024, gt=0)
    max_wait_seconds: float = Field(default=20, gt=0)

    def limits(self) -> BatchLimits:
        return BatchLimits(self.max_records, self.max_bytes, self.max_wait_seconds)


class EventTimeSpec(_Frozen):
    field: str
    allowed_lateness: str = "PT0S"
    on_late: Literal["drop", "quarantine", "append"] = "quarantine"


class CheckpointSpec(_Frozen):
    lease_ttl_seconds: float = Field(default=60, gt=0)


class StreamSettings(_Frozen):
    name: str
    poll_interval_seconds: float = Field(default=15, gt=0)
    batch: BatchSpec = Field(default_factory=BatchSpec)
    event_time: EventTimeSpec | None = None
    checkpoint: CheckpointSpec = Field(default_factory=CheckpointSpec)


# Sinks a stream can write to: the shared ones, and Iceberg, which commits each batch
# as one snapshot tagged with the batch id, so a replayed batch is not appended twice.
StreamSinkSpec = Annotated[
    ParquetSinkSpec | DuckDBSinkSpec | PostgresSinkSpec | IcebergSinkSpec,
    Field(discriminator="type"),
]


class StreamSpec(_Frozen):
    """Top-level Hasta YAML model, deliberately separate from batch PipelineSpec."""

    name: str
    source: StreamSourceSpec
    sink: StreamSinkSpec
    stream: StreamSettings
    state_dir: str = ".arsenal"
    validation: ValidateSpec | None = Field(default=None, alias="validate")
    contract: ContractSpec | None = None
    schema_drift: Literal["allow", "warn", "block"] = "allow"
    dlq_retention_days: int | None = Field(
        default=None,
        gt=0,
        description=(
            "Delete quarantined rows and messages after this many days, while the stream runs. "
            "The reason file stays, so `hasta status` still alerts. Unset keeps them until "
            "you delete them."
        ),
    )

    @field_validator("state_dir", mode="before")
    @classmethod
    def _coerce_state_dir_to_str(cls, value: object) -> object:
        return str(value) if isinstance(value, Path) else value

    @field_validator("name")
    @classmethod
    def _name_is_path_safe(cls, value: str) -> str:
        if not value or "/" in value or "\\" in value or ".." in value:
            raise ValueError("stream name must be non-empty and path-safe")
        return value

    @model_validator(mode="after")
    def _outbox_requires_cdc_capable_sink(self) -> StreamSpec:
        if self.source.type == "database_outbox" and self.sink.type not in {"duckdb", "postgres"}:
            raise ValueError(
                f"database_outbox requires a transactional CDC sink (duckdb or postgres), "
                f"not {self.sink.type}"
            )
        return self

    def revision_payload(self) -> dict[str, Any]:
        """What identifies this stream's output — never credentials.

        Header *values* carry tokens that get rotated; keying batch identities on
        them would give an uncommitted batch a new identity after a rotation and
        write it twice. Only header names are part of the revision.
        """

        payload = self.model_dump(mode="json", by_alias=True)
        # How long quarantined rows are kept does not change what is written.
        payload.pop("dlq_retention_days")
        source = cast(dict[str, Any], payload["source"])
        headers: object = source.get("headers")
        if isinstance(headers, dict):
            source["headers"] = sorted(cast(dict[str, Any], headers))
        if source.get("type") == "kafka":
            # A Kafka batch is identified by topic and offsets. Broker addresses
            # and connection settings change when a cluster moves; they must not
            # give an uncommitted batch a new identity.
            for key in (
                "bootstrap_servers",
                "properties",
                "sasl_username_env",
                "sasl_password_env",
            ):
                source.pop(key, None)
            if source.get("on_bad_message") == "fail":
                # The behaviour before the option existed: streams that do not use it keep
                # the revision, and so the batch identities, they already have.
                source.pop("on_bad_message")
        sink = cast(dict[str, Any], payload["sink"])
        if sink.get("type") == "iceberg":
            # Catalog properties hold tokens and endpoints (with ${VAR} already filled
            # in). A rotated token must not give an uncommitted batch a new identity:
            # the table and its merge key say what the output is.
            sink.pop("catalog", None)
        return payload
