# Hasta (`de-hasta`)

Leased REST, Kafka and Postgres outbox microbatch ingestion with durable
checkpoints and deterministic batch identities. CDC v1 consumes immutable `I`/`U`/`D`
outbox envelopes ordered by `sequence`, then applies them transactionally to
DuckDB or Postgres with an event-id ledger for replay safety.

`hasta run stream.yaml --once` processes at most one available batch. A table
cursor declaration is validated conservatively but is not treated as CDC: it
cannot observe hard deletes, so use an outbox when deletes matter. Binlog/WAL
or other database-log CDC, raw SQL, and long-running daemon supervision are not
part of v1.

## Quickstart

```bash
python examples/hasta/fake_orders_api.py          # terminal 1: a local cursor API
hasta run examples/hasta/orders-stream.yaml       # terminal 2: stream until stopped
```

`Ctrl-C` (or `SIGTERM` from a supervisor) finishes the batch in flight, commits
it, releases the lease and prints the run report with `"stopped": true`. A second
signal aborts immediately; the next run resumes from the last committed batch.

## Kafka and Redpanda

`pip install "de-hasta[kafka]"` adds a `kafka` source (confluent-kafka; with the
full CLI, `uv tool install "de-arsenal[streaming]" --with confluent-kafka`). Each JSON
message value becomes a row, with `_kafka_partition`, `_kafka_offset`,
`_kafka_timestamp` (ms) and `_kafka_key` beside its fields; `value_format: raw`
keeps the value as text instead.

```yaml
source:
  type: kafka
  bootstrap_servers: localhost:19092
  topic: orders
  start: earliest          # or latest
```

A complete spec with a contract and late-event handling is
[examples/hasta/kafka-orders.yaml](https://github.com/Meerkatia/de-arsenal/blob/main/examples/hasta/kafka-orders.yaml),
and [examples/hasta/produce_orders.py](https://github.com/Meerkatia/de-arsenal/blob/main/examples/hasta/produce_orders.py)
writes synthetic orders to a topic at a chosen rate.

How it differs from a consumer group:

- **Hasta owns the offsets.** They are stored in the stream checkpoint and
  advance only after the sink has written the batch. Nothing is committed to the
  broker, so `hasta checkpoint show` is the one place to read where a stream is.
- **A batch is bounded.** A poll reads at most up to each partition's high
  watermark at the start of the poll, and stops at `max_records`, `max_bytes` or
  `max_wait_seconds`.
- **A crash replays the same batch.** If the process dies after the sink wrote a
  batch but before the checkpoint moved, the next run re-reads exactly that
  offset range from the ledger instead of polling a bigger batch, so the batch
  keeps its identity and a Parquet sink does not get a second copy. Tested on a
  real Redpanda broker: 20,000 orders through eight such crashes while a producer
  kept writing arrive exactly once (`tests/test_kafka_redpanda.py`).
- **Deleted offsets fail the poll.** If retention or compaction removed offsets
  the checkpoint still needs, the run stops with an error naming the range;
  `hasta checkpoint reset --confirm` restarts from the oldest message.
- **One bad message need not stop the stream.** By default (`on_bad_message: fail`) a
  value that is not a JSON object stops the stream at that offset. With
  `on_bad_message: quarantine` the message, its offset and the reason go to
  `<state_dir>/dlq/<name>/<batch id>-messages.parquet`, the rest of the batch loads and the
  checkpoint moves on. Messages that break the `contract` on their own (a wrong type, or a
  missing or null value in a non-nullable column) or have an unusable event time are set
  aside the same way. Only the user who runs the stream can read the file. With
  `dlq_retention_days: 30` a running stream deletes the set-aside rows after 30 days and keeps
  the reason file; without it they stay until you delete them. `hasta status` alerts until you have looked at the file and deleted it;
  nothing re-reads a set-aside message by itself, so send a corrected one to the topic.
- **`hasta status` asks the broker how far behind the stream is.** `backlog` has
  `records_behind`, `oldest_waiting_seconds` and each partition's position and end. The
  stream is `lagging` when the oldest waiting message is older than `--max-lag-seconds`,
  even if batches keep committing, and a quiet topic with nothing waiting is healthy.
  Consumer-group tools cannot show this, because the offsets are in Hasta's checkpoint.
  `--offline` skips the broker and judges by the last commit. `arsenal status` asks the
  broker too and has the same option.
- **`hasta status --fail-on-alert` is for timers and cron.** It exits 1 when `health.alert` is
  true and 2 when the broker does not answer, with the reason on stderr. Without the option
  the exit code stays 0, as before: `hasta status stream.yaml --fail-on-alert || notify`.
- Broker addresses and connection `properties` are not part of the batch
  identity, so moving a cluster does not re-write uncommitted batches. Secrets go
  in `sasl_username_env` / `sasl_password_env`; `properties` refuses keys that
  look like secrets.


## Iceberg sink

`pip install "de-hasta[iceberg]"` lets a stream write straight to an Apache Iceberg
table (pyiceberg; any catalog it reads: REST such as Cloudflare R2 Data Catalog,
SQL, Glue). Each batch is one snapshot tagged with the batch id. A runner that dies
after the snapshot and before its checkpoint replays the batch under the same id,
and the sink sees the id in the table's history and does not append it again; with
`merge_key` the batch is upserted instead.

```yaml
sink:
  type: iceberg
  table: seoul.bike_status
  catalog:
    type: rest
    uri: https://catalog.cloudflarestorage.com/<account>/<bucket>
    warehouse: <account>_<bucket>
    token: ${R2_CATALOG_TOKEN}
```

Catalog properties (tokens, endpoints) are not part of the stream revision, so
rotating a token or moving the catalog keeps batch identities. Expiring snapshots
removes the record of which batches were appended: for a long-lived append table,
keep snapshots longer than a crashed runner can stay down, or use a `merge_key`.
fons reads the table through the same catalog (`iceberg://` source).
Kafka into Iceberg through crashing runners is tested against Redpanda
(`tests/test_kafka_redpanda.py`).

## Operating a stream

| Command | What it does |
|---|---|
| `hasta run spec.yaml --once` / `--max-batches N` | Process one or N batches, then exit |
| `hasta checkpoint show spec.yaml` | JSON: checkpoint (generation, position, watermark), lease holder and expiry, ledger totals by status, rows/bytes/late rows, sink target. for Kafka also the backlog (`--offline` skips it). `hasta status` is an alias |
| `hasta checkpoint reset spec.yaml` | Dry-run: prints the checkpoint before/after and what will be re-written |
| `hasta checkpoint reset spec.yaml --confirm` | Starts a new generation from the source's beginning. Refused while a live runner holds the lease |

A reset keeps the batch ledger for audit and gives every replayed batch a new
identity, so the replay is written again. A Parquet sink appends files: clear
its output first if you do not want both copies. DuckDB/Postgres sinks upsert
by `merge_key`; an Iceberg sink without one appends the replay as new snapshots.

### Guarantees

Each batch is written before its checkpoint advances, and the checkpoint commit
is fenced by the lease. A crash at any point replays at most the uncommitted
batch under the same identity, which the sink writes idempotently: 100,000
events through 12 crashing runners arrive exactly once
(`tests/test_resume_100k.py`).

### Limits (v1)

- By default a null cursor ends the stream permanently (`_hasta_exhausted`).
  For a feed that answers `next: null` when it is caught up, set
  `cursor.on_null: last_event_id`: the stream keeps polling, asking for events
  after the last event id it committed (the API must accept that id as the
  cursor). Empty caught-up polls share one ledger row.
- Put tokens in `headers` through `${ENV_VAR}` (substituted when the spec loads).
  Header *values* are not part of the stream revision, so rotating a token
  never changes batch identities.
- One runner per stream (single-host SQLite lease); no daemon supervision.
- Kafka: one topic per stream, JSON objects or raw text values (no Avro or
  Protobuf schema registry), read_committed isolation. A Parquet sink appends;
  for current-state tables use a DuckDB, Postgres or Iceberg sink with a `merge_key`.
