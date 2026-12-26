<img src="https://raw.githubusercontent.com/Meerkatia/de-arsenal/main/docs/assets/libra-icon.svg" width="64" height="64" alt="Libra icon">

# Libra (`de-libra`)

> The scales. Weigh what the old SQL and the new SQL produce, before you trust the change.

**Experimental.** Commands and options may still change within 1.x; the rest of DE Arsenal
follows the 1.0 stability promise.

When an AI assistant (or a person) edits a SQL model, Libra runs the old and the new
version inside your warehouse and reports how the results differ: row counts, empty and
duplicate keys, keys that appear on only one side, how many values changed per column,
numeric totals, and added, removed or retyped columns.

Only aggregates come back. No row leaves the warehouse, so there is nothing to sample,
cache or translate: Databricks SQL runs on Databricks, Snowflake SQL on Snowflake.

![git diff removes one filter line from a TPC-H revenue model; libra diff then reports 9,978 rows before and after with no duplicate keys, 4,402 rows with changed values, revenue up by 393,546,450.91, and the removed filter on line 9 as the likely cause](https://raw.githubusercontent.com/Meerkatia/de-arsenal/main/docs/assets/libra-diff.gif)

```bash
pip install 'de-libra[databricks]'      # or [snowflake]; DuckDB needs no extra

libra diff models/orders.sql --git main --key order_id --engine databricks
libra diff --before old.sql --after new.sql --key order_id --database warehouse.duckdb
```

| Option | Effect |
|---|---|
| `SQL --git REF` | Compare a file with its version at a git ref |
| `--before A --after B` | Compare two files |
| `--key COL` | Match rows on this column (repeat for a composite key). Without it only per-side profiles, column totals and the schema are compared |
| `--engine duckdb\|sqlite\|databricks\|snowflake` | Where both queries run. Default `duckdb`. `sqlite` runs SQLite's own SQL (a local copy of Cloudflare D1, for example) |
| `--database PATH` | DuckDB or SQLite file, opened read-only |
| `--where COND` | Apply a condition to both results, to limit the cost |
| `--fail-on 'dup_keys>0'` | Exit 1 when a condition holds. Repeatable, or comma-separated |
| `--format text\|json\|markdown` | Markdown suits a pull request comment; JSON suits an agent |
| `--arche DIR` | Point each difference at the SQL line that likely caused it, from an arche run (below) |
| `--arche-base DIR` | arche run of the old commit, so only JOINs, filters and GROUP BYs the change added or removed are named |
| `--contract FILE` | Score both results against a contract (below) and name the rules the change broke |
| `--html PATH` | Also write an offline HTML report |
| `--notes FILE` | Text shown in the HTML report in a box marked "not measured" |
| `--timeout SECONDS` | Statement timeout set on the warehouse session (default 600) |

`--fail-on` metrics: `rows_before`, `rows_after`, `rows_delta`, `null_keys`,
`null_keys_before`, `dup_keys`, `dup_keys_before`, `only_before`, `only_after`,
`in_both`, `changed_rows`, `columns_added`, `columns_removed`, `columns_retyped`, and with
`--contract`, `contract_broken` (rules that passed before and fail after) and
`contract_failing` (rules failing after).

Exit codes: 0 no condition held, 1 a `--fail-on` condition held, 2 tool error.

## Which line caused it (with arche)

[arche](https://github.com/Meerkatia/arche) reads SQL statically and records column lineage
with source lines. Give Libra an arche run of the changed repo and the report names the
line behind each difference:

```bash
python3 -B arche/scripts/arche.py . --out /tmp/arche-head            # head commit
git worktree add /tmp/base main && python3 -B arche/scripts/arche.py /tmp/base --out /tmp/arche-base
python3 -B arche/scripts/changes.py --out /tmp/arche-head --base main --head HEAD --base-out /tmp/arche-base

libra diff models/orders.sql --git main --key order_id \
  --arche /tmp/arche-head --arche-base /tmp/arche-base
```

```text
order_id duplicates       0 -> 173
                          <- likely models/orders.sql:7 (added: JOIN key orders.order_id, refunds.order_id)
column added              discount_rate (DECIMAL(2,1))
                          <- likely models/orders.sql:5 (added: 0.1 AS discount_rate)
column retyped            amount DECIMAL(22,1) -> DECIMAL(23,1)
                          <- likely models/orders.sql:3 (redefined: o.amount + COALESCE(r.fee, 0) AS amount)
```

- A column that changed is linked to the line where arche saw it added, removed or redefined.
- More duplicate keys are linked to JOIN and GROUP BY keys the change added or removed; keys
  appearing or disappearing are linked to filters and JOIN keys.
- A filter or JOIN condition that still reads the same column but now says something else
  (`status IN ('delivered', 'returned')` -> `status IN ('delivered', 'returned', 'shipped')`)
  is shown as `changed`, with the old and new condition, next to keys that appeared or
  disappeared and next to rows whose values changed. This needs an arche run that records
  condition text (arche releases after 1.6.0) and `--arche-base`.
- These are candidates from static analysis, never proof, and the report says so. Without
  `--arche-base`, every JOIN, filter and GROUP BY in the file is listed as `present`.
- Only arche's output files are read; arche is not a dependency.

## Score against a contract

```yaml
# contract.yaml
name: orders
allow_extra: false            # a column not listed here fails "no extra columns"
columns:
  - {name: order_id, nullable: false, unique: true}
  - {name: amount, type: numeric, min: 0}
  - {name: status, type: string, accepted: [open, paid, void]}
```

`type` is a family: `numeric`, `string`, `date`, `timestamp` or `boolean`. Each rule is one
count of violating rows, computed in the warehouse for both results. The score is the share
of rules with no violation, graded on Censor's scale (A+ 95, A 90, B 80, C 70, D 60, else F).

```text
contract orders               10/10 (A+) -> 8/10 (B)
  broken: order_id unique     0 -> 173 violating
  broken: * no extra columns  0 -> 1 violating
```

`--fail-on 'contract_broken>0'` turns a broken rule into exit 1.

## Publish a model only if its result passes

`CREATE OR REPLACE TABLE x AS SELECT ...` replaces `x` whatever comes out: a join that doubles
the rows, or a column that went empty because an API renamed a field. `libra publish` builds
the model beside the table first and replaces the table only when the result passes.

```yaml
# models.yaml, in build order
name: shop
engine: {type: spark, remote: "sc://localhost:15002"}   # or {type: duckdb, database: shop.duckdb}
models:
  - sql: sql/orders_daily.sql          # one CREATE OR REPLACE TABLE ... AS SELECT ...
    key: [day, store_id]
  - sql: sql/late_stores.sql
    key: [store_id]
    accept: [rows_after]               # may be empty
    block_on: [changed_rows>1000]
    contract: contracts/late_stores.yaml
```

```text
$ pip install 'de-libra[spark]' && libra publish models.yaml
BLOCKED    lab.seoul.commerce_area_10m  rows 6 -> 12  (3.2s)
  columns_emptied>0: payments_max (in all 6 new rows)
  lab.seoul.commerce_area_10m was not changed; the new result is in lab.seoul.commerce_area_10m__libra_audit
PUBLISHED  lab.seoul.commerce_type_10m  rows 36 -> 72  (3.2s)
```

1. The model is built into `x__libra_audit` with the same table options.
2. It is compared with the current `x`, in aggregate, like `libra diff`.
3. If nothing blocks, the model's own statement replaces `x`, reading the audit table. What
   lands is what was checked, and readers see the old table or the new one, never half.

| Blocks by default when | Metric |
|---|---|
| The result has no rows | `rows_after==0` |
| Rows fell by more than half | `rows_drop_pct>50` |
| A column was removed or changed type | `columns_removed>0`, `columns_retyped>0` |
| A column that held values is NULL in every row, or in all the rows added since | `columns_emptied>0` |
| With `key`: a key is NULL or repeated | `null_keys>0`, `dup_keys>0` |
| With `contract`: a rule fails | `contract_failing>0` |

`block_on` adds conditions on any `--fail-on` metric; one on a metric in the table replaces
that default. `accept` turns a metric off for the model, and `--accept columns_removed` for one
run, when the change is meant. A first build has nothing to compare with, so only the
conditions on the new result apply.

`--check-only` builds and checks without publishing. `--model NAME` runs one model.
`--format json` suits an agent. Models that read from a blocked or failed model are skipped;
the others still run. Exit 0 when every model was published or had nothing new,
1 when one was blocked, 2 when one could not run. Each result is recorded in `<state_dir>/<name>.libra.db` (SQLite) with the
Iceberg snapshot before and after, so a published table can be put back with
`CALL <catalog>.system.set_current_snapshot('<schema>.<table>', <before_snapshot>)`.

What it does not do:

- It writes the result twice, once to the audit table and once to the table.
- Without an `incremental` block it rebuilds the whole table whenever a source has changed.
  Incremental models and skipping need Spark and Iceberg; DuckDB keeps no snapshots to tell
  what is new, so there every model is rebuilt each time.
- A source that stops sending rows is not noticed: the table is then the same as before.
- With Iceberg it checks that nobody else wrote the table during the check, just before it
  publishes. A write in the moment between is overwritten, as with the plain statement.
- `LOCATION` is refused, because the audit table would write over the same files.
- Databricks and Snowflake are not supported as publish engines yet.
- `[spark]` installs `pyspark-client`. It is the same Python module as the full `pyspark`, so
  keep the two in separate environments.

### Skip what did not change, and publish side by side

On Spark with Iceberg a model is `UNCHANGED`, and nothing is built, when every table it reads has
the same rows and columns as at its last publication, and neither its SQL file, its checks nor its
table changed since. Compaction does not count as a change. Whenever that cannot be told, the
model is built: it reads a view, files, or a table without snapshots, or it uses `now()`, `rand()`
or another function that answers differently each time. `--full` builds everything. A user-defined
function that changes its answer, or that reads tables itself, is not noticed; give such a model
`skip_unchanged: false`.

`jobs: 2` at the top of the file, or `--jobs 2`, publishes up to two models at the same time
(Spark only, 1 by default). Two models that touch the same table keep the order they are listed
in, and a model that reads a view waits for all the ones before it, since the view may read their
tables. Models that read a blocked one are still skipped.

Measured on the streaming lab's seven models with 1.3 million source rows, on a Spark with 2 CPUs
and 3 GB, and 120 ms added to each request to storage to act like a remote one:

| | time | peak memory of Spark |
|---|---|---|
| nothing new | 8 s | |
| new rows for five models, `--jobs 1` | 110 s | 1.4 GB |
| the same, `--jobs 2` | 75 s | 1.5 GB |
| the same, `--jobs 3` | 62 s | 1.7 GB |
| the same, `--jobs 4` | 69 s | 1.7 GB |
| `--full`, `--jobs 3` | 109 s | 1.8 GB |

The same seven models against tables on Cloudflare R2, each timed once, on a server that was also
loading its streams:

| | time |
|---|---|
| first run, all seven built, `--jobs 1` | 259 s |
| new rows for three models, `--jobs 1` | 107 s |
| new rows for the same three, `--jobs 2` | 77 s |
| nothing new, `--jobs 2` | 14 s |

Most of a small model's time is waiting for storage, which is why more jobs than CPUs still help
a little. Full rebuilds of large tables need the memory of all that run together, so start with 2.

A Spark server that stays up also keeps a history of the queries it ran, 1,000 by default, even
with its web page off. Each publication adds dozens, so its memory use climbs until the history is
full. `spark.sql.ui.retainedExecutions 20` keeps it short.

### Rebuild only what changed

A model that groups an append-only Iceberg table by a time window can say so, and then only the
windows that new rows fall in are rebuilt:

```yaml
  - sql: sql/bike_station_5m.sql
    key: [station_id, bucket_ms]
    incremental:
      source: lab.seoul.bike_status_raw
      time: observed_at_ms        # epoch milliseconds
      window: 5m                  # s, m, h or d
      bucket: bucket_ms           # the result column with the window's start
```

The SQL file stays the full model. Each run reads the rows appended since the last published
source snapshot, finds their windows, recomputes those windows from all of their source rows
and merges them in one commit. A row that arrives four days late is new too, so its old window
is rebuilt. A key that its window no longer has is deleted. If nothing is new, the model is
`UNCHANGED` and the table is not touched.

The checks compare the rebuilt windows, and the 12 windows before them, with the same part of
the table. `rows_drop_pct` counts the rebuilt windows only. Conditions such as
`rows_after<1000`, and a contract's `unique`, see that part too, not the whole table.

**The whole table is rebuilt instead** when that is the only safe answer, and the run says why:
the first build, a changed SQL file or `incremental` block, a source that was updated or had rows deleted, a
source snapshot that has expired, a table that something else wrote, or `--full`. Compaction of
either table does not cause one.

**Partition the table by the window's column**, for example
`PARTITIONED BY (truncate(86400000, bucket_ms))` for one partition a day. MERGE rewrites every
file it touches; without partitions that can be the whole table, and slower than a full rebuild.

**Queries that could mix windows are refused** before anything runs: a join, a second table, a
window function without the window's column in `PARTITION BY`, `LIMIT`, `now()`. A user-defined
function that changes its answer is not noticed. `libra publish models.yaml --verify` builds the
whole model from the same source snapshot, compares it with the table row by row and exits 1 if
they differ. It costs a full build, so run it once a day, not every time.

Measured with Spark 4.0.1 and Iceberg 1.10.1 on one machine with local storage: 19 million source
rows, four new windows and two late ones of 2,740 keys each. With checks, a full rebuild took
177 s and an incremental one 10 s, with the same result.

How much it saves depends on the size of the source, because every run also pays a fixed cost
for its checks and the MERGE. On Cloudflare R2 Data Catalog with about 970,000 source rows a full
rebuild took 45 to 48 s and an incremental one 27 to 29 s. On a few thousand rows it saves nothing.

## HTML report

`--html report.html` writes one file that opens offline, in light or dark mode: headline
cards, the summary with its likely-cause links, per-column profiles and the contract rules.
The report data is embedded as JSON (`<script id="libra-report">`). Numbers are printed from
that data only; `--notes notes.txt` adds an explanation in a separate box labelled as
written by a person or an assistant, not measured.

## In a pull request (GitHub Action)

The repository root is a GitHub Action. It runs `libra diff` on a changed SQL file, writes the
report to the job summary, and comments it on the PR. Later pushes edit that comment instead of
adding new ones, one comment per SQL file.

```yaml
on: pull_request
permissions:
  contents: read
  pull-requests: write
jobs:
  libra:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7
        with:
          fetch-depth: 0 # the base branch's version of the SQL file
      - uses: Meerkatia/de-arsenal@v1.10.0
        with:
          sql: models/orders.sql # compared with origin/<base branch>
          key: o_orderkey
          engine: databricks
          fail-on: dup_keys>0
        env:
          DATABRICKS_SERVER_HOSTNAME: ${{ secrets.DATABRICKS_SERVER_HOSTNAME }}
          DATABRICKS_HTTP_PATH: ${{ secrets.DATABRICKS_HTTP_PATH }}
          DATABRICKS_TOKEN: ${{ secrets.DATABRICKS_TOKEN }}
```

| Input | Default | |
|---|---|---|
| `sql` | | SQL file to compare with its version at `git-ref` |
| `git-ref` | `origin/<base branch>` | Ref to compare `sql` against |
| `before`, `after` | | Two files, instead of `sql` |
| `key` | | Key column; comma-separate a composite key |
| `engine` | `duckdb` | `duckdb`, `sqlite`, `databricks` or `snowflake` |
| `database`, `where`, `contract`, `fail-on` | | As the CLI options of the same name |
| `comment` | `true` | Comment on the PR; the job summary is always written |
| `version` | `>=1.1.0,<2` | de-libra version specifier |
| `package` | `de-libra` | Package to run; a path such as `./packages/libra` runs a checkout |
| `github-token` | `github.token` | Token for the comment; needs `pull-requests: write` |

The step fails when a `fail-on` condition holds (exit code 1) or libra cannot run (2); the
`exit-code` and `report` outputs give the same to later steps. For dbt models, compile
both versions and pass them as `before` and `after`. A SQL file the PR adds has
nothing to compare against and is reported as new, not as a failure. On PRs from forks the
token cannot write comments: the report stays in the job summary and the step still passes or
fails on libra's result. A comment is kept per SQL file, so two steps on the same file share one. Credentials stay in the step's `env`, as for the CLI below.

## Connections

Credentials come from environment variables only and never appear in output or errors.

| Engine | Variables |
|---|---|
| Databricks | `DATABRICKS_SERVER_HOSTNAME`, `DATABRICKS_HTTP_PATH`, `DATABRICKS_TOKEN` |
| Snowflake | `SNOWFLAKE_ACCOUNT` (account identifier, `ORG-ACCOUNT`), `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD` (a password or a programmatic access token); optional `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`, `SNOWFLAKE_ROLE` |

Or name a [fons](https://github.com/Meerkatia/fons) source with `--source NAME` in place of
`--engine`: Postgres, MySQL, SQLite and DuckDB run in DuckDB here; Redshift, Trino and Presto
in the engine; Snowflake and Spark through `fons pull --on`; an Iceberg REST catalog
(`iceberg` kind) in fons's own DuckDB through `fons pull`. For Iceberg, name the source after
the catalog the SQL uses (`lab.seoul.events` needs a source `lab`): the
[streaming lab](../../docs/streaming-lab.md) runs one shortage-threshold change on Spark and on
the same tables through fons and gets the same report.

## What it guarantees, and what it does not

For `libra diff`. It never writes to the warehouse; only `libra publish` does.

- Your SQL is sent unchanged. Libra parses it only to refuse anything that is not a single
  query (DDL, DML, several statements, or template tags such as dbt's `{{ ref() }}`:
  pass `dbt compile` output instead).
- A model file that builds a table from one query (`CREATE TABLE x AS SELECT ...`,
  `CREATE VIEW x AS SELECT ...`, `INSERT INTO x SELECT ...`) is accepted: Libra runs only the
  query inside, rewritten by sqlglot in the engine's dialect, and never creates the table.
- Returned values are counts, sums, approximate distinct counts, and the minimum and
  maximum of numeric columns. String values are never returned.
- Value changes are counted over keys that occur exactly once on both sides. Duplicated
  keys are reported, not compared.
- Columns whose type changed are listed but their values are not compared.
- The report shows whether the engine has been run against a real warehouse. DuckDB,
  Databricks and Snowflake all have (below); an engine added later starts out marked
  "not yet verified".
- Each comparison runs a handful of aggregate queries over both results. On large tables,
  use `--where` to limit what is scanned.

## Used by an agent

An agent can check a change with one call: `libra diff MODEL.sql --git HEAD~1 --source <fons
source> --key ... --arche <head run> --arche-base <base run>`. In the fons benchmark
([bench/tokens](https://github.com/Meerkatia/fons/tree/main/bench/tokens#checking-a-change-before-it-is-merged-with-libra),
Claude Sonnet, 5 model changes, 3 runs each), an agent whose shell could run only `libra`,
`git` and `cat` got 15/15 with 9,006 median input tokens, 3 turns and $0.122 for all 15 runs.
An agent with `sqlite3` and `git` writing its own before/after queries also got 15/15, with
12,714 tokens, 4 turns and $0.179. The changes were small and the data local.

## Tested on real data

**Databricks Free Edition, serverless SQL warehouse, 2026-12-04.** The old query read
`samples.tpch.orders` from 1998-07-01; the new one multiplied `o_totalprice` by 1.1 and
LEFT JOINed `samples.tpch.lineitem` on the order key for line numbers 1 and 2:

```text
engine: databricks

rows                      102,941 -> 191,045 (+88,104)
o_orderkey duplicates     0 -> 88,104
o_orderkey empty          0 -> 0
keys only before          0
keys only after           0
rows with changed values  14,837 / 14,837
keys not compared         88,104 (duplicated on a side)
  o_totalprice            14,837 changed, total 15,561,679,365.10 -> 33,620,449,108.80
column added              l_shipmode (string)
```

Every order with two or more line items appears twice after the JOIN (88,104 extra rows,
one per such order), and every comparable order's price changed. The total more than
doubles because it sums the duplicated rows: the fan-out inflates revenue, which is what
the duplicate-key line warns about. (That run predates the `verified` flag flip, so its
header still read "not yet verified".)

**Snowflake trial account, `COMPUTE_WH`, 2026-12-04.** The same two queries against
`SNOWFLAKE_SAMPLE_DATA.TPCH_SF1`, with `--key o_orderkey` (Snowflake returns the column as
`O_ORDERKEY`; keys and contract columns match case-insensitively). Authenticated with a
programmatic access token passed as `SNOWFLAKE_PASSWORD`:

```text
engine: snowflake

rows                      20,572 -> 38,263 (+17,691)
O_ORDERKEY duplicates     0 -> 17,691
O_ORDERKEY empty          0 -> 0
keys only before          0
keys only after           0
rows with changed values  2,881 / 2,881
keys not compared         17,691 (duplicated on a side)
  O_TOTALPRICE            2,881 changed, total 3,117,388,031.68 -> 6,739,958,512.90
column added              L_SHIPMODE (TEXT)
```

The pattern matches the Databricks run on a smaller scale factor. (Recorded before the
`verified` flag flip, so its header still read "not yet verified".)
