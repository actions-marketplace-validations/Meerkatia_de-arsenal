---
name: stream
description: Pull a continuously growing REST feed or a Postgres outbox into a DE Arsenal project in small batches with Hasta, resuming exactly where it stopped. Use when data keeps arriving and a nightly file pull is too slow or misses deletes, for change data capture from an outbox table, or for "실시간으로 받아 줘", "새로 생긴 주문만 계속 가져와", "삭제도 반영돼야 해", "스트리밍 붙여 줘".
---

# Stream

Hasta reads a source in microbatches and writes each batch before it moves its
checkpoint, so a crash replays at most the batch in flight, under the same
identity, and the sink writes it once. Hasta is beta: pin the version on the
machine that runs it.

Choose it only when the plain collect guide does not fit:

| Situation | Use |
|---|---|
| files or an API pulled once a day or hour | ingest (`arsenal run` on a schedule) |
| a REST feed with a cursor (`after=`, `next_cursor`) that keeps growing | `rest_poll` here |
| rows must follow inserts, updates **and deletes** in Postgres | `database_outbox` here |

A table cursor (`updated_at > last`) cannot see hard deletes. If deletes matter,
ask whether the source system can write an outbox table; say so plainly if it
cannot.

## 1. Write the stream spec

Start from the stream spec reference in DE Arsenal's documentation and this
shape (a REST feed into Parquet):

```yaml
name: orders
state_dir: .arsenal/hasta
source:
  type: rest_poll
  url: <the feed's address>
  limit_param: limit
  record_path: data
  cursor:
    request_param: after          # query parameter the API reads
    response_path: next_cursor    # where the next cursor is in the response
    event_id_path: id             # stable id per event; required
stream:
  name: orders
  poll_interval_seconds: 30
  batch: { max_records: 500, max_bytes: 5000000, max_wait_seconds: 10 }
  checkpoint: { lease_ttl_seconds: 60 }
contract:
  on_violation: quarantine        # a bad batch goes to the DLQ, never to the sink
  allow_extra: true
  columns:
    - {name: id, type: int64, nullable: false}
sink:
  type: parquet
  path: data/orders
```

Fill `url`, the cursor paths and `event_id_path` from one real response: fetch
it once and show the person where each value came from. A token is read
from an environment variable that the person sets and the spec names; never
ask them to paste the token.

If the API answers `next: null` when it is caught up rather than finished, set
`cursor.on_null: last_event_id`. Without it, a null cursor ends the stream for good.

## 2. Run one batch, then a few

```bash
hasta run orders-stream.yaml --once           # at most one batch, then exit
hasta checkpoint show orders-stream.yaml      # JSON: position, ledger totals, rows
hasta run orders-stream.yaml --max-batches 5
```

After `--once`, read `checkpoint show` and count the sink rows:

```bash
arsenal query "SELECT count(*) AS n, count(DISTINCT id) AS ids FROM './data/orders/*.parquet'"
```

`n` and `ids` should match. Run `--once` again and confirm the position moved
and no id appears twice.

## 3. Make it part of the project

Inside a project, add the stream to `arsenal.yaml`. `arsenal run` then does one
catch-up pass (up to `max_batches`) after the collect pipelines and before the
transforms:

```yaml
streams:
  - spec: orders-stream.yaml
    max_batches: 20
```

For a stream that should run all the time instead, `hasta run orders-stream.yaml`
runs in the foreground until stopped. `Ctrl-C` or `SIGTERM` finishes the batch
in flight and commits it. Keep one runner per stream: a second one waits on the
lease. Hasta does not supervise itself; the operate guide covers keeping a
process alive.

## 4. Start over

```bash
hasta checkpoint reset orders-stream.yaml            # dry run: shows before and after
hasta checkpoint reset orders-stream.yaml --confirm  # new generation from the beginning
```

Ask before `--confirm`. A Parquet sink appends, so the replay is written next to
the old files; clear `data/orders` first if only one copy is wanted. DuckDB and
Postgres sinks upsert by `merge_key` and need no clearing.

## Done when

- `hasta run <spec> --once` exits 0 and `hasta checkpoint show <spec>` shows the
  position advanced.
- Row count equals distinct `event_id` count in the sink after two passes.
- If in `arsenal.yaml`, `arsenal check` passes and `arsenal run` reports the stream.
