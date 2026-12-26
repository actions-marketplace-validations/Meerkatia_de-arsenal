<a href="https://meerkatia.github.io/"><img src="docs/assets/meerkatia.svg" width="168" alt="Meerkatia"></a>

[Install](https://meerkatia.github.io/#install) · [Demo](https://meerkatia.github.io/#demo) · [Guide](https://meerkatia.github.io/projects/de-arsenal/)

<img src="docs/assets/meerkatia.webp" width="160" height="160" alt="Meerkatia · Workshop · Craftsperson">

# DE Arsenal

### Your pipeline failed halfway. Pick up where it stopped.

<img src="docs/assets/terminal/de-arsenal.gif" width="760" alt="Real Bash session: arsenal check validates collect.yaml and transform.yaml, arsenal run fetches 1 file and writes the clean table, fons queries the Parquet output and prints orders 3 and revenue 159.49, then a second arsenal run skips the finished file (fetched=0 skipped=1) and the same query still prints orders 3 and revenue 159.49">

<sub>A real run, recorded in Bash: check the specs, run the pipeline, query the result, run it again. The finished file is skipped and the numbers stay the same. [How it was recorded](https://github.com/Meerkatia/meerkatia.github.io/tree/main/_demo/terminal)</sub>

**Data pipelines you can kill, rerun, and check before they publish, including the SQL your AI just changed.**

DE Arsenal ingests files, APIs and databases into Parquet, transforms them with DuckDB, and
shows what a new batch would change before it replaces anything. A run killed halfway picks
up where it stopped without duplicating a row. Pipelines are YAML files on one machine; there
is no server to run.

**English** | [한국어](README.ko.md)

[![PyPI](https://img.shields.io/pypi/v/de-arsenal?label=de-arsenal)](https://pypi.org/project/de-arsenal/)
[![Python](https://img.shields.io/pypi/pyversions/de-arsenal)](https://pypi.org/project/de-arsenal/)
[![CI](https://github.com/Meerkatia/de-arsenal/actions/workflows/ci.yml/badge.svg)](https://github.com/Meerkatia/de-arsenal/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)

## Try it in a minute

```bash
uv tool install de-arsenal          # or: pip install de-arsenal
arsenal init csv-cleanup            # scaffolds a project with a sample CSV in input/
arsenal run                         # ingest, then transform
arsenal query "SELECT * FROM './data/clean/*.parquet' LIMIT 10"
```

The sample has four rows with one exact duplicate and zip codes that start with `0`. The
result has three rows, and the zip codes keep their leading zeros:

```text
┌───────┬──────────┬─────────┬────────┐
│  id   │ customer │   zip   │ amount │
│ int64 │ varchar  │ varchar │ double │
├───────┼──────────┼─────────┼────────┤
│     1 │ Alice    │ 02139   │   42.5 │
│     2 │ Bob      │ 94105   │   17.0 │
│     3 │ Carol    │ 01234   │  99.99 │
└───────┴──────────┴─────────┴────────┘
```

CI runs the same `init` and `run` on every change (`tests/e2e/test_recipes.py`).

To try it without installing anything, put `uvx --from de-arsenal` in front of each command,
for example `uvx --from de-arsenal arsenal init csv-cleanup`. It needs only
[uv](https://docs.astral.sh/uv/).

To use your own data, replace `input/sample.csv`, or point `collect.yaml` at your files and
edit `transform.yaml` to say what the clean table should hold. `arsenal check` validates both
without running anything, and `arsenal run` again only processes what is new.

### Start with an agent

The skill needs Python 3.11+ and the separate CLI. Check `arsenal --version`.
If missing, run `uv tool install de-arsenal`. If the terminal still cannot find it,
run `uv tool update-shell` and reopen the terminal.

**Claude Code**

```text
/plugin marketplace add Meerkatia/skills
/plugin install de-arsenal@meerkatia
```

**Codex**

```sh
codex plugin marketplace add Meerkatia/skills
codex plugin add de-arsenal@meerkatia
```

Restart Codex after installation. Try either prompt in your agent.

> Run the sample CSV project twice in a new folder. Did the row count change?

> Combine the Excel files in this folder into one table and remove the duplicates.

The agent writes the specs, runs them and reports in row counts. Other agents:
[Describe it to an agent](#describe-it-to-an-agent).

## What it does

![pugio run killed with kill -9 halfway through 80 API pages, then the same command: 30 pages skipped, 50 written, 80,000 rows and 80,000 distinct ids](docs/assets/kill-rerun.gif)

- **Kill it any time.** Each page, file or batch is recorded when its write finishes. Stop a
  run with Ctrl-C or `kill -9` and run it again: finished units are skipped. In four
  crash-injected experiments on real APIs and data, reruns ended with **0** duplicate or
  missing rows ([Tested on real data](#tested-on-real-data)).
- **See the change before it lands.** `arsenal dataset preview` counts the rows a new batch
  would add, remove and update, with before and after values, and `apply` publishes exactly
  what you saw or refuses.
- **No silent successes.** A path that matches no files, a paging mode that cannot work with
  its parameter, and columns whose type differs between files are errors or warnings. Five
  real-data bugs that once ended in "success" are now tests.
- **Nothing hidden.** Specs are plain YAML, `gladius compile` prints the DuckDB SQL a
  transform will run, and every output is an ordinary file in your working directory.
- **Streams too (1.6.0).** Hasta reads a Kafka or Redpanda topic in microbatches and keeps the
  offsets in its own checkpoint, moved only after the batch is written. On a real Redpanda
  broker, 20,000 orders went through eight crashes between the write and the checkpoint while a
  producer kept writing, and each arrived exactly once (`pip install "de-hasta[kafka]"`,
  [Hasta README](packages/hasta/README.md#kafka-and-redpanda)).
- **Publishing that skips what did not change (1.10.0).** `libra publish` leaves a model alone when
  every table it reads is as it was at its last publication, and `--jobs 2` publishes models that
  share no table at the same time. On Cloudflare R2, seven models with nothing new took 14 seconds
  instead of the 4 minutes of the first run. Spark with Iceberg
  ([how](packages/libra/README.md#skip-what-did-not-change-and-publish-side-by-side)).
- **Models that rebuild only what changed (1.9.0).** Name a model's Iceberg source and time window,
  and `libra publish` rebuilds only the windows that new rows fall in, late rows included, then
  checks and merges them. When it cannot be sure which rows are new it rebuilds everything and
  says why; `--verify` compares the table with a full build. Spark with Iceberg
  ([how](packages/libra/README.md#rebuild-only-what-changed)).
- **SQL models checked before they replace a table (1.8.0).** `libra publish` builds a model beside
  its table, compares the two and replaces the table only if the result passes: no lost rows or
  columns, no column gone empty, no duplicate keys. Runs on Spark with Iceberg and on DuckDB
  ([how](packages/libra/README.md#publish-a-model-only-if-its-result-passes)).
- **Streams that say how far behind they are (1.8.0).** `hasta status` counts the Kafka records still
  waiting, and `on_bad_message: quarantine` sets a broken message aside instead of stopping the stream.
- **Streams into Iceberg (1.7.0).** Hasta writes each batch as one Iceberg snapshot tagged with
  its batch id, so a batch replayed after a crash is not appended twice (`pip install "de-hasta[iceberg]"`).
  The [streaming lab](docs/streaming-lab.md) runs Seoul public feeds through Redpanda, Hasta and
  Iceberg (local, or Cloudflare R2 Data Catalog) into Spark SQL, then checks through fons that every
  message landed once and that Spark and DuckDB give the same answer on the same SQL file.
- **Same YAML on Spark.** The [local lab](docs/local-lab.md) runs one transform on DuckDB and on
  Spark on Kubernetes over TPC-H data and compares the answers. At 59M rows, DuckDB took 10.1 s
  and Spark 104.7 s on one 4 vCPU machine, and TPC-H Q1 matched on every group.
- **Fast on a laptop.** 9.55M rows loaded in 4.0 s and 19.7M rows transformed in 6 s on a
  4 vCPU machine.

What is and is not guaranteed, per sink and per tool, is in [docs/08-limits.md](docs/08-limits.md).
The core runs on one machine. Ballista runs the same transform on Spark on Kubernetes when the
data outgrows it, and there is no comparison with other tools yet.

## Four ways to use it

| You have | Use | Section |
|---|---|---|
| Sources to collect and clean on a schedule | A project of YAML specs, run with `arsenal run` | [Try it in a minute](#try-it-in-a-minute), then [Examples](#examples) |
| Files or a table snapshot that must be reviewed before they replace the published result | `arsenal dataset`, no YAML | [Review, then publish](#review-then-publish) |
| A SQL change, often written by an AI, that you need to check against real data | `libra diff` (new in 1.0) | [Check what a SQL change does to the data](#check-what-a-sql-change-does-to-the-data) |
| A request in plain words | The agent skills, which write and run the specs for you | [Describe it to an agent](#describe-it-to-an-agent) |

All of them write ordinary files in the working directory: specs, output and bookkeeping.

## Part of a family: check what AI changed before you trust it

DE Arsenal and [arche](https://github.com/Meerkatia/arche) are built around one idea: **check
what AI changed in your code and data before you trust it.**

| Question | Tool |
|---|---|
| Where does this code change reach? Which files, tables and columns? | **arche**: a source-backed map of the repository, with column lineage and change impact |
| How much did that SQL change move the result data? | **libra** (`de-libra`): runs the old and new SQL inside your warehouse and compares the results |
| Is the checked data safe to publish and keep running? | **arsenal**: review-then-publish datasets and pipelines that resume without duplicates |

Each tool works on its own. Together, arche finds the columns a change touches, libra
measures what happened to them, and arsenal publishes only what you reviewed.

## Review, then publish

For a folder of CSV, JSONL, Parquet or Excel files that keeps changing, `arsenal dataset` shows
what the new files would change before anything is replaced. Use one working directory
per dataset.

```bash
arsenal dataset preview --files 'input/*.csv' --key id    # writes nothing; prints the change and a version
arsenal dataset apply   --files 'input/*.csv' --key id --expect <version>
arsenal dataset preview                                    # later runs reuse the saved rules
arsenal status                                             # last success, data period, any failure
```

The preview compares the files with the last publication and counts rows `added`,
`removed` and, with `--key`, `updated` with their before and after values. `apply`
replaces the whole published snapshot in one transaction (`.arsenal/dataset.duckdb`,
table `published`). `--expect` refuses the apply if the files or the publication changed
after the preview you looked at.

| Option | Effect |
|---|---|
| `--key <column>` | Rows are matched on this column, so edits show as `updated`. It must be unique and never empty |
| `--distinct` | Keep one copy of rows that are identical in every column. Without it, repeated rows are kept |
| `--time-column <column>` | Report the first and last timestamp the data covers |
| `--measure <column>` | Report the total of a numeric column and how it changed |
| `--max-age-hours <n>` | `arsenal status` exits 1 when changed input has not been published for this long |
| `--postgres-table <schema.table>` with `--postgres-dsn-env <VAR>` | `apply` also replaces that Postgres table's rows with the snapshot, in one transaction. Needs `de-arsenal[postgres]`; the schema must exist |

- Excel workbooks (`.xlsx`, `.xlsm`, `.xlsb`, `.xls`) need `de-arsenal[excel]`. The first
  sheet is read as text, like CSV, so leading zeros survive. `~$` lock files are skipped.
- A file removed from the folder drops out of the next publication. A row deleted at the
  source is reported as `removed`.
- A failed or refused apply keeps the last successful publication. `arsenal status`
  reports `failed` until the next successful apply.
- With `--postgres-table`, the Postgres table is written first. If that fails, the apply
  fails and both the Postgres table and the local publication keep the previous
  snapshot; the error never shows the DSN. Views and grants on the table survive each
  publication. An existing table must already have the snapshot's columns and types. The
  one gap, a local commit failing right after Postgres committed, is in
  [docs/08-limits.md](docs/08-limits.md).
- Columns or types that differ from the published ones are refused. A column that is
  empty in every row of one snapshot is not a type change.
- With `de-arsenal[catalog]`, `aquila scan` then
  `aquila lineage published --direction up --format mermaid` draws the path from input
  to publication with its row count, data period and latest attempt.

To publish a database table this way, export it as a snapshot file first. The
[Cloudflare D1 example](examples/real-world/d1-snapshot/README.md) has a read-only
exporter and the record of a run against a production table.

## Check what a SQL change does to the data

When an AI assistant edits a JOIN or a `SUM`, the tests can pass while the numbers move.
`libra diff` (package `de-libra`, new in 1.0) runs the old and the new SQL
**inside your warehouse** and brings back only aggregate differences: row counts, duplicate
keys, and how many values changed in each column. No raw rows leave the warehouse by default.

![git diff removes one filter line from a TPC-H revenue model; libra diff then reports 9,978 rows before and after with no duplicate keys, 4,402 rows with changed values, revenue up by 393,546,450.91, and the removed filter on line 9 as the likely cause](docs/assets/libra-diff.gif)

A walkthrough of this run: [Libra: see what a SQL change does to the result before you merge it](https://meerkatia.github.io/projects/de-arsenal/blog/libra-check-sql-change/).

```bash
uv tool install de-libra
libra diff --before old.sql --after new.sql --key o_orderkey --engine databricks
```

A real run on a Databricks serverless SQL warehouse against `samples.tpch`, where the new
query added a LEFT JOIN to `lineitem`:

```text
rows                      102,941 -> 191,045 (+88,104)
o_orderkey duplicates     0 -> 88,104
keys not compared         88,104 (duplicated on a side)
  o_totalprice            14,837 changed, total 15,561,679,365.10 -> 33,620,449,108.80
```

The JOIN fanned every multi-line order out into duplicates, and total revenue more than
doubled. Tests that only check the query runs would pass.

- **Points at the line.** Give it two arche snapshots (`--arche DIR --arche-base DIR`) and each
  difference names the code change that likely caused it, such as
  `<- likely models/orders.sql:7 (added: JOIN key orders.order_id, refunds.order_id)`. These
  links come from static analysis: candidates, not proof, and the output says so.
- **Inputs:** a file compared against a Git revision (`--git main`), or two files
  (`--before`/`--after`). `--where` narrows both sides to the same slice.
- **Engines:** DuckDB, Databricks and Snowflake, each verified with a real run (Databricks Free
  Edition and a Snowflake trial on the TPC-H samples). Keys and contract columns match
  case-insensitively, so `--key o_orderkey` finds Snowflake's `O_ORDERKEY`.
- **CI and agents:** `--fail-on 'dup_keys>0'` exits non-zero, and `--format text|json|markdown`
  gives a PR comment or an agent the same numbers.
- **Grades both sides.** `--contract orders.yaml` (types, nullability, uniqueness, ranges,
  accepted values) counts each rule in the warehouse for the old and new result and grades
  them on Censor's A+ to F scale: `contract orders  10/10 (A+) -> 8/10 (B)`, then
  `broken: order_id unique  0 -> 173 violating`. `--fail-on 'contract_broken>0'` stops CI on it.
- **Offline report.** `--html report.html` writes one file, light or dark. Every number comes
  from embedded JSON; notes you or an agent add (`--notes`) sit in a box marked "not measured".

**In pull requests.** The repository is also a GitHub Action that comments this report on
every PR that changes a SQL file, and updates the comment on later pushes:

```yaml
- uses: actions/checkout@v7
  with:
    fetch-depth: 0
- uses: Meerkatia/de-arsenal@v1.10.0
  with:
    sql: models/orders.sql
    key: o_orderkey
    fail-on: dup_keys>0
```

Setup for each engine and the full run: [packages/libra/README.md](packages/libra/README.md).
Inputs, warehouse credentials and fork PRs are covered in the same README.
A worked example, a JOIN that passed CI and made revenue five times bigger, with the comment the
Action posted: [the write-up](https://meerkatia.github.io/en/join-five-times-revenue/) and
[KooEric/libra-demo#1](https://github.com/KooEric/libra-demo/pull/1).

When an agent checks the change, Libra also saves tokens. In the fons benchmark, an agent
asked what five model changes did to their results (one was a refactor that changes nothing)
got 15/15 both ways; with one `libra diff` call on a fons source plus arche's changed lines
it used 29% fewer input tokens and cost 32% less than an agent writing its own queries with
`sqlite3` and `git`, and it never touched the database directly. Numbers and runs:
[Meerkatia/fons bench/tokens](https://github.com/Meerkatia/fons/tree/main/bench/tokens#checking-a-change-before-it-is-merged-with-libra).

## Describe it to an agent

> Combine the Excel files in this folder into one table and remove the duplicates.

![Claude Code with the de-arsenal plugin, asked through /de-arsenal:start to merge three Latin-1 employee CSVs and drop duplicate employee ids: it profiles the files with pugio, writes UTF-8 copies, previews and publishes with arsenal dataset, and reports 480 rows to 400 with the leading zeros kept](docs/assets/agent-excel-merge-en.gif)

The agent skills inspect the data, write the specs, run them and report in row counts.
The specs stay ordinary YAML: you can edit them by hand, and `arsenal check` validates
every spec without running anything.

Install the CLI once on the machine that runs the work, then add the skills to your agent:

| Where | Type this |
|---|---|
| Terminal (the CLI) | `uv tool install de-arsenal` (or `pip install de-arsenal`) |
| Claude Code | `/plugin marketplace add Meerkatia/skills`, then `/plugin install de-arsenal@meerkatia` |
| Codex | `codex plugin marketplace add Meerkatia/skills` → `codex plugin add de-arsenal@meerkatia` |

Then open a new session in the folder with your data and say what you want, for example:

| You say | The agent |
|---|---|
| "Clean up the CSV files in `input/` and remove duplicates." | Looks at the files, writes `collect.yaml` and `transform.yaml`, runs them and reports rows in and out |
| "Pull this API every morning and keep only new records." | Writes the collect spec with paging and a schedule (cron, Task Scheduler or GitHub Actions) |
| "Show me what the new file would change before you publish it." | Runs `arsenal dataset preview` and lists added, removed and changed rows |
| "Check how my SQL change alters the result." | Runs `libra diff` on the old and new SQL and reports changed rows and columns |
| "Yesterday's run failed. Why?" | Reads the error and the run log, and suggests the fix |

Everything the agent writes stays as files you can read and edit, and `arsenal dataset apply`
publishes only what the preview showed. The Claude Code plugin installs twelve skills, one per pipeline stage: `start`, `ingest`,
`stream`, `transform`, `dispatch`, `trust`, `detect`, `evaluate`, `verify`, `ask`, `operate`
and `doctor`. Codex gets the same guides as one skill, `skills/de-arsenal/`, which is built
from them. They also build into a skill ZIP for ChatGPT and Claude uploads, and
into an `AGENTS.md` and Cursor rules for Codex, Cursor, Copilot and agents driven by a
local model. Setup, and what has and has not been run, are in
[docs/agent-skills.md](docs/agent-skills.md). For recurring work, keep
the project on the machine that runs the job.

## Tools

`arsenal` runs a whole project. Each tool underneath also installs and runs on its own,
and they exchange data only as Parquet files.

| Tool | Does | Package | Status |
|---|---|---|---|
| **Arsenal** | Project CLI: `init`, `check`, `run`, `status`, `query`, `peek` (masked preview); `dataset` to review and publish files; three starter recipes | `de-arsenal` | stable |
| **Pugio** | Ingestion: REST, CSV/JSONL/Excel, databases, dlt sources → Parquet, DuckDB, Postgres, S3/GCS, Redshift and Iceberg (both experimental). `pugio transfer`: Hive/Redshift query → S3 → Redshift `COPY` without pulling rows through ([experimental](examples/transfer/README.md)) | `pugio` | stable |
| **Gladius** | YAML transforms compiled to DuckDB SQL; incremental runs, Python UDFs, ad-hoc queries | `de-gladius` | stable |
| **Libra** | Data diff for SQL changes: runs the old and new SQL inside DuckDB, Databricks or Snowflake and returns only aggregate differences (row counts, duplicate keys, changed values); with two arche snapshots, names the code change that likely caused each one. New in 1.0 | `de-libra` | experimental |
| **Onager** | Small-file compaction and isolated backfills for local Parquet | `de-onager` | beta |
| **Scutum** | Library: Arrow data contracts and a file lock (used by Pugio) | `de-scutum` | beta |
| **Scorpio** | Library: freshness checks and stream health (used by `status` commands) | `de-scorpio` | beta |
| **Spatha** | Library: pick runnable tasks from dependencies, signals, priority and time windows. No scheduler daemon | `spatha` | beta |
| **Hasta** | Streaming: microbatches from a cursor API or a Kafka/Redpanda topic, Postgres outbox CDC | `de-hasta` | beta |
| **Ballista** | Runs a Gladius transform on Spark/Kubernetes and commits to Iceberg | `de-ballista` | beta |
| **Aquila** | Catalog in one SQLite file: datasets, schema history, lineage (including `arsenal dataset` publications), contracts, tags | `de-aquila` | preview |
| **Augur** | Natural-language questions to SQL, with an eval harness; Claude, OpenAI or a local model | `de-augur` | experimental |
| **Pilum** | Reverse ETL: send changed records to HTTP endpoints and Slack, once per change | `de-pilum` | experimental |
| **Censor** | Audit: grades a project from its files and, with `--tier standard`, from its run state and data. Read-only; names what to fix, with evidence. Also runs as `arsenal eval` | `de-censor` | experimental |
| **Vigil** | Detection: runs rule files over a normalized security-log table, records each alert once, and reports ATT&CK techniques that have no rule. Ships with a CloudTrail recipe | `de-vigil` | experimental |

**stable**: YAML fields are only added within a minor series, and state files migrate
forward. **beta**: works and is tested, but has little use outside this repo.
**preview / experimental**: formats and commands may change in any release.
Only tools marked stable carry that commitment. Each release's changes are in the
[CHANGELOG](CHANGELOG.md).

## Install

| You want | Install |
|---|---|
| Ingest, transform, query, recipes | `uv tool install de-arsenal` |
| …plus Excel input (`.xlsx`, `.xlsm`, `.xlsb`, `.xls`) | `uv tool install "de-arsenal[excel]"` |
| …plus a Postgres sink, or `arsenal dataset` publishing to Postgres | `uv tool install "de-arsenal[postgres]"` |
| …plus a Redshift sink | `uv tool install "de-arsenal[redshift]"` |
| …plus Hive as a `pugio transfer` source | `uv tool install "de-arsenal[redshift,hive]"` |
| …plus an Iceberg sink (readable from Trino) | `uv tool install "de-arsenal[iceberg]"` |
| …plus streaming and CDC (Hasta) | `uv tool install "de-arsenal[streaming]"` |
| …plus Spark-on-Kubernetes runs (Ballista) | `uv tool install "de-arsenal[distributed]"` |
| …plus the catalog (Aquila) | `uv tool install "de-arsenal[catalog]"` |
| …plus reverse ETL (Pilum) | `uv tool install "de-arsenal[dispatch]"` |
| …plus project audits with `arsenal eval` (Censor) | `uv tool install de-arsenal --with de-censor` |
| Checking a SQL change against warehouse data (Libra) | `uv tool install de-libra` |
| …plus detection rules over security logs (Vigil) | `uv tool install de-vigil` |
| …plus dbt or dlt projects | `"de-arsenal[dbt]"` · `"de-arsenal[dlt]"` |
| A single tool | `pip install pugio` · `de-gladius` · `de-hasta` · `de-aquila` · `de-pilum` · `de-censor` · `de-vigil` · … |

The base install does not pull in Spark, Kubernetes, Iceberg or Postgres drivers
(`packages/arsenal/tests/test_base_install.py` checks this).
Installing `de-arsenal` also puts `pugio` and `gladius` on PATH, so `pugio status` and
`arsenal collect status` both work.
From source: clone, `uv sync`, and prefix commands with `uv run`.

## Examples

Every block below runs from a clone of this repository.

**Ingest and transform, offline** ([examples/quickstart](examples/quickstart)):

```bash
cd examples/quickstart
pugio run collect.yaml                 # orders.csv → ./data/orders
gladius compile transform.yaml         # print the SQL
gladius run transform.yaml             # → ./data/orders_clean
gladius query "SELECT * FROM './data/orders_clean/*.parquet'"
```

**Ingest from a REST API** (needs a GitHub token):

```bash
export GITHUB_TOKEN=ghp_...
pugio run examples/github-issues.yaml
pugio status examples/github-issues.yaml --cost --max-age-seconds 86400
```

**Stream from a cursor API** (`[streaming]`):

```bash
python examples/hasta/fake_orders_api.py &
hasta run examples/hasta/orders-stream.yaml      # Ctrl-C commits the batch in flight
hasta checkpoint show examples/hasta/orders-stream.yaml
```

**Send changed records to an endpoint** (`[dispatch]`):

```bash
python examples/pilum/fake_alerts_api.py &
export ALERTS_URL=http://127.0.0.1:8766/alerts
pilum plan examples/pilum/alerts.yaml            # what would be sent; sends nothing
pilum run examples/pilum/alerts.yaml             # sends 2 records
pilum run examples/pilum/alerts.yaml             # sends nothing: nothing changed
```

**Catalog a project** (`[catalog]`), from any project directory that has run:

```bash
aquila scan
aquila search orders
```

Ballista needs a Kubernetes cluster, object storage and an Iceberg catalog; its setup is
in [packages/ballista/README.md](packages/ballista/README.md). To try it on one machine,
`packages/ballista/lab/lab.sh up` starts kind, MinIO, an Iceberg catalog and Spark, and
`lab.sh run 10` pushes 60M TPC-H rows through DuckDB and Spark and compares the answers
([docs/local-lab.md](docs/local-lab.md)).

To run a project on a schedule (cron, GitHub Actions, containers), start from
[examples/deploy](examples/deploy).

Recipes for `arsenal init`: `csv-cleanup` (folder of CSVs → dedup and cast),
`github-issues` (REST API → clean table), `api-to-postgres` (REST API → validation →
Postgres upsert, needs `[postgres]`).

## Security model

Data leaves your machine on four paths: LLM prompts (Augur), agent previews (`arsenal peek`),
error text and logs, and Pilum endpoints. All four go through one set of deterministic rules in
`arsenal_core.security`, which classify each column as `sensitive`, `categorical`, `free_text`
or `plain` from its name, its type and a sample of its values.

- A `sensitive` value does not leave on these paths unless a file you wrote allows it.
  `sensitivity.yaml` sets a column's class, and a Pilum spec must list a sensitive column under
  `safety.allow_sensitive` before a run will send it.
- `arsenal peek` shows sensitive cells as `***`. Augur sends sample values of `categorical`
  columns only.
- `censor audit . --tier standard` lists what can leave, by column name and count.
- Classification reads a sample, so a rare PII value in a harmlessly named column can be
  missed. Output you ask for, such as `arsenal query` or `augur ask` results, is not masked.

The table of what leaves and what is held back on each path, the classification rules, the
limits and what is not covered are in [docs/security-model.md](docs/security-model.md).

## Tested on real data

The test suite passing was not enough: three releases were needed for bugs that only real
data showed. This section is the record of what was run against real APIs and files,
what broke, and what is still unproven. Environment for the experiments: Linux, 4 vCPU,
15 GB RAM. Every number is from an actual run; specs to repeat them are in
[experiments/real-data/](experiments/real-data/README.md), the full report in
[docs/11-real-data-experiments.md](docs/11-real-data-experiments.md) (Korean).

| | |
|---|---|
| Crash-injected runs that ended with a duplicate or a missing row | **0** of 4 experiments (1, 2, 4, 5) |
| Silent data-loss bugs found by real data, all fixed | **5** (0.5.3: 2, 0.6.0: 3) |
| Largest real load | 9.55M rows in 4.0 s; 19.7M rows transformed in 5.96 s |
| A production database table through review and publish | 3,365 rows: 793 added, 2,559 updated and 0 removed between two real states |
| Automated tests | Over 2,000, run in CI on Linux, macOS and Windows with Python 3.11 and 3.12; also weekly and on every pull request against the newest dependency releases (DuckDB 2.x included) |

### What these runs do and do not show

- **Shown:** after a crash at any point tried, a rerun produced the same rows as the
  source with no duplicates, on page-numbered and link REST paging, a bulk load and a
  stream. A finished run is a sub-second no-op.
- **Shown:** a coverage figure near 89% did not catch bugs that sit between the spec and
  what real APIs and files mean. The test suite now runs the recipes users receive and
  the README's first commands.
- **Not shown:** throughput against real network sources. The largest API run is 9,554
  rows; it proves correctness, not speed.
- **Not shown:** behaviour over time. Every run above is a single execution; nothing has
  run on a schedule for weeks.

The eight experiments with their output, the bugs only real data found, and how each sink
was verified are in [docs/real-data.md](docs/real-data.md).

## Documentation

| | |
|---|---|
| [docs/quickstart.md](docs/quickstart.md) | (Korean) The four-command walkthrough, the commands of each CLI, an operations checklist |
| [docs/tools.md](docs/tools.md) | When to use each tool, with a short start for each |
| [docs/agent-skills.md](docs/agent-skills.md) | Agent skills: install, what each skill does, what was run |
| [docs/reference/](docs/reference/) | Every YAML field, generated from the code |
| [docs/08-limits.md](docs/08-limits.md) | Guarantees and non-guarantees |
| [docs/fons.md](docs/fons.md) | Name a source registered with fons (`from:`, `--source`, `--postgres-source`) instead of repeating a connection string |
| [docs/exit-codes.md](docs/exit-codes.md) | Exit codes of every CLI: 0 ok, 1 the check found a problem, 2 the command could not run |
| [docs/security-model.md](docs/security-model.md) | What can leave the machine on each path, how columns are classified, limits |
| [docs/real-data.md](docs/real-data.md) | The eight real-data experiments, the bugs they found, how each sink was verified |
| [docs/11-real-data-experiments.md](docs/11-real-data-experiments.md) · [experiments/](experiments/real-data/README.md) | Results on real APIs and data (GitHub, GitLab, airports CSV, NYC taxi), bugs found, limits confirmed |
| [docs/local-lab.md](docs/local-lab.md) | One-machine lab: kind + MinIO + Iceberg + Spark on Kubernetes over TPC-H, DuckDB vs Spark answers and timings |
| [docs/streaming-lab.md](docs/streaming-lab.md) | Streaming lab: Seoul feeds → Redpanda → Hasta → Iceberg (local or R2) → Spark SQL, checked through fons; optional Databricks load |
| [examples/real-world/](examples/real-world/) | Specs for GitHub, Notion, Slack, Stripe and data.go.kr; the Cloudflare D1 snapshot exporter |
| [examples/deploy/](examples/deploy/README.md) | Running on a schedule with cron, GitHub Actions or a container |
| [CHANGELOG.md](CHANGELOG.md) · [upgrade to 0.9](docs/upgrade-0.9.md) | What changed and how to upgrade |
| [docs/README.md](docs/README.md) | Design documents, decision records and release procedure |

The reference and changelog are in English. The guides and design documents are in Korean.

## Contributing

Fixes, tests and docs are welcome. Start with a
[`good first issue`](https://github.com/Meerkatia/de-arsenal/labels/good%20first%20issue) and read
[CONTRIBUTING.md](CONTRIBUTING.md) for setup, checks and review. If DE Arsenal is useful to you,
a star helps other people find it.

## License

[Apache-2.0](LICENSE)
