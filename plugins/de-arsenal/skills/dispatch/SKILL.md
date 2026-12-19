---
name: dispatch
description: Send records from a DE Arsenal output to an HTTP API or a Slack channel with Pilum, once per change. Use for reverse ETL, pushing scores or alerts into another system, notifying a channel about new rows, or "결과를 우리 서비스 API로 보내 줘", "새로 생긴 건만 슬랙에 알려 줘", "바뀐 고객만 CRM에 올려 줘".
---

# Dispatch

Pilum compares a dataset with a local ledger of what the destination already
accepted, and sends only the difference. Pilum is experimental: its YAML and
ledger can change in any 0.x release, so pin the version.

This guide sends data to someone else's system. Treat every first run as a
decision the person makes, not something you do on your own.

## 1. Agree on three things first

- **Which records.** The dataset (a Parquet folder or a DuckDB query), and the
  key that identifies a record. A wrong key sends duplicates.
- **Which change counts.** `mode`:

  | `mode` | Sends |
  |---|---|
  | `insert` | only keys never sent before |
  | `upsert` (default) | new keys and keys whose content changed |
  | `mirror` | the above, plus a delete request for keys that left the source |

- **Where.** The endpoint, and where the person keeps its token. Prefer a test
  endpoint or a test channel for the first run.

## 2. Write the spec

```yaml
name: churn-alerts
source:
  type: parquet
  path: data/marts/churn_risk
key: [customer_id]
mode: upsert
destination:
  type: http
  url: <the endpoint the person named>
  body: { id: "{customer_id}", score: "{risk_score}" }
  idempotency_header: Idempotency-Key
  rps: 5
```

For Slack, `type: slack` and a `text:` template such as
`"{customer_id}: risk {risk_score}"`. Every field is in the dispatch spec
reference in DE Arsenal's documentation.

A token, or a Slack address that works like one, never goes into the spec as
its value. The spec refers to it by the name of an environment variable that
the person sets, in `url` or `headers` only, and that value is never stored.
`body` and `text` do not read variables, so never put a secret there.

## 3. Plan, then run

```bash
pilum plan churn.yaml     # counts and sample keys; sends and writes nothing
```

Show the person the counts: how many would be inserted, updated, deleted, and a
few sample keys. Wait for a yes. Then:

```bash
pilum run churn.yaml
pilum status churn.yaml   # JSON: ledger size, last run, dead letters
```

Safety rails stop a run and say why; do not add the override flag on your own:

| Refusal | Flag the person may approve |
|---|---|
| first run larger than 1,000 records | `--confirm-initial-load` |
| `mirror` would delete more than half the ledger | `--confirm-deletes` |

An empty or mis-pointed source looks like "everything was deleted". Check the
source row count with `arsenal query` before approving `--confirm-deletes`.

A column classified sensitive (email, phone, card number, ...) among those sent
stops the run with no flag to skip it (0.9.0+; `pilum plan` warns first). Send
only the columns needed with `body`, or ask the person whether the column may
leave; if yes, they list it under `safety.allow_sensitive` in the spec. Never
change how a column is classified to get past this; ask the person.

## 4. Failures

`pilum run` exits 1 when any record was not delivered, and 2 when it could not run
at all (bad spec, destination unavailable). Read `pilum status`:

- 408, 429, 5xx and network errors are retried, then left queued for the next
  run, then parked as dead letters after `dlq.after_attempts` tries.
- Other 4xx park the record at once with the response text. Show it; it usually
  names the bad field.
- 401 or 403 stops the run. The token is wrong or expired; ask the person to
  replace it.

After the cause is fixed, `pilum replay churn.yaml` puts dead letters back in
line for the next run.

`pilum reset churn.yaml --confirm` forgets everything sent, so the next run
sends it all again. Ask first, and say how many records that is.

## 5. Delivery is at-least-once

A record is marked sent only after a 2xx. A crash between the response and the
ledger write sends it again with the same idempotency key. It is exactly-once
only if the endpoint deduplicates on that header; Slack does not. Tell the
person this when the destination matters.

Pilum is not run by `arsenal run`. Schedule `pilum run` after the pipeline in
the same job (operate guide), so it only sends finished data.

## Done when

- `pilum plan` counts were shown and approved before the first `pilum run`.
- `pilum run` exits 0 and `pilum status` exits 0 (no dead letters, no alerts).
- A second `pilum plan` right after shows nothing left to send.
