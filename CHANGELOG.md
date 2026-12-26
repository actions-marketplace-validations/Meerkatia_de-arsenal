# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).
From 1.0.0 the project follows [Semantic Versioning](https://semver.org/):
commands, options, spec fields, exit codes, storage formats and state files
change incompatibly only in a new major version. Packages marked
experimental (Pilum, Vigil, Libra) are outside that promise until they say
otherwise. Every internal dependency is pinned to the current minor
(`>=1.10,<1.11`), so all packages are installed and upgraded together.
Before 1.0.0, the minor was the breaking axis.

## [Unreleased]

## [1.10.0] - 2026-12-26

### Added

- **Libra:** `libra publish --jobs N`, or `jobs: N` in the spec, publishes models that share no
  table at the same time (Spark only, 1 by default). Models that touch the same table keep
  their listed order.

### Changed

- **Libra:** on Spark with Iceberg, `libra publish` leaves a model alone when nothing it reads has
  changed since its last publication, and reports `UNCHANGED`. Before, only incremental models did.
  Models that read views, files or tables without snapshots, or use functions such as `now()`,
  are still built each time. `--full` builds everything, and `skip_unchanged: false` turns it
  off for one model.
- **Streaming lab:** Spark keeps the history of its last 20 queries instead of 1,000, so its
  memory grows less from one publication to the next.

## [1.9.0] - 2026-12-26

### Added

- **Libra:** incremental models. With an `incremental` block, `libra publish` rebuilds only the
  time windows that rows appended to the Iceberg source since the last run fall in, late rows
  included, checks them and merges them. It rebuilds everything when it cannot be sure which
  rows are new, and refuses queries that could mix windows. `--full` forces a full rebuild and
  `--verify` compares the table with one. Spark with Iceberg only.
- **Streaming lab:** the four 5- and 10-minute models are incremental and partitioned by day.
  `./lab.sh check` compares them with a full build, and `./lab.sh lag` shows how many messages a
  feed has not loaded yet. `./lab.sh incremental-check` tries late, changed and deleted rows on
  made-up data.
- **Hasta:** `hasta status --fail-on-alert` exits 1 when the stream needs attention and 2 when
  the Kafka broker does not answer, so a timer or cron job can notify. Without the option it
  still exits 0.
- **Hasta:** `dlq_retention_days` in a stream spec deletes quarantined rows and messages after
  that many days while the stream runs. The reason file stays, so the alert does too. Unset
  keeps them, as before.

### Changed

- **Arsenal:** `arsenal status` asks the Kafka broker how far behind each stream is and exits 1
  when one falls behind. Before, it only looked at the last commit, so a stream that kept
  committing too slowly looked healthy. `--offline` keeps the old behaviour.
- **Pugio, Hasta:** DLQ files are readable only by the user who writes them (`0600`, in a `0700`
  directory). They hold the raw rows, and before they followed the umask.

## [1.8.0] - 2026-12-26

### Added

- **Libra:** `libra publish models.yaml` builds each SQL model beside its table, compares the
  result with the current table and replaces the table only if it passes. By default it blocks
  on no rows, rows down by more than half, removed or retyped columns, a column gone NULL
  (in every row or in all new rows), and NULL or duplicate keys. Models that read a blocked one
  are skipped. Engines: Spark over Spark Connect (`pip install "de-libra[spark]"`; Iceberg
  tested) and DuckDB. `libra diff` still never writes.
- **Streaming lab:** `./lab.sh transform` runs the models through `libra publish`, in the Spark
  Connect server that is already running instead of a second driver.
- **Hasta:** `on_bad_message: quarantine` on a Kafka source. A message that is not a JSON
  object, that breaks the contract's types or nullability, or whose event time cannot be read
  is kept in the DLQ with its offset and the reason, and the stream goes on. Before, one such
  message stopped the stream at that offset on every run. `fail` stays the default.
- **Hasta:** `hasta status` asks the Kafka broker how far behind the stream is: records
  behind per partition and how long the oldest one has waited (`backlog`). A stream that keeps
  committing but falls behind is now `lagging`, and a quiet topic with nothing waiting is no
  longer `lagging` because its last commit is old. `--offline` keeps the old behaviour.

### Fixed

- **Streaming lab:** the live price feed repeats records across pages (up to 3 copies), and
  `market_prices_latest` counted each copy. It now keeps one and is checked on `record_id`. The
  mock feeds repeat records the way the live ones do, and the feed stops if the fields that
  make a `record_id` are all missing instead of giving every record the same one.
- **Streaming lab:** `./lab.sh transform` without a feed looked for raw tables in the lab's own
  Spark container even when `LAB_SPARK_REMOTE` named another server. It now asks that server.
- **Hasta:** a field missing from the first message of a Kafka batch was dropped from the
  whole batch. Every field of every message is now a column.
- **Pugio, Hasta:** a REST or dlt page (and a Hasta `rest_poll` response) kept only the fields
  of its first record. A field that first appeared in a later record was dropped for the whole
  page, with no warning. Every field is now loaded, and records without it get null. A DuckDB
  or Postgres table that was created without such a column now stops the run and names the
  column, as it already did when the first record had it: add the column with `ALTER TABLE`,
  then run again. Pages loaded before the upgrade are not re-read by themselves.
- **Pugio:** the DuckDB sink matched columns by position. A page whose fields came in another
  order could put values in the wrong columns; it now matches them by name.

## [1.7.0] - 2026-12-25

### Added

- **Hasta:** streams can write straight to an Apache Iceberg table (`sink: {type: iceberg}`,
  `pip install "de-hasta[iceberg]"`), through any pyiceberg catalog including Cloudflare R2
  Data Catalog. Each batch is one snapshot tagged with the batch id, so a batch replayed after
  a crash is not appended twice; with `merge_key` it is upserted. Catalog properties are left
  out of the stream revision, so rotating a catalog token keeps batch identities. Tested from
  Kafka (Redpanda) through crashing runners.
- **Libra:** `--source` takes a fons `iceberg` source (an Iceberg REST catalog; needs fons 0.7.0 or later), run
  in fons's DuckDB through `fons pull`. Its policy is applied by fons, so a policy does not
  refuse it.
- **Streaming lab** (`examples/streaming-lab`, [docs](docs/streaming-lab.md)): Seoul public
  feeds (따릉이, 실시간 상권현황 card payments by business type, 시영주차장 free spaces, and
  daily 문화행사 and 생필품 가격 snapshots; or mock)
  → Redpanda → Hasta → Iceberg (a local REST catalog on MinIO, or R2 Data Catalog with
  `LAB_CATALOG=r2`) → Spark SQL, then a check through fons that every message landed once and
  that Spark and DuckDB give the same answer on the same SQL file. `./lab.sh export` and
  `./lab.sh databricks` push a day to a Databricks volume and build the same models in Delta
  (run on a Free Edition workspace with the real R2 tables). Images have arm64 builds.

### Fixed

- **Libra:** a report on a fons spark source says `engine: spark`, not the dialect name
  `databricks`; an iceberg source says `duckdb (iceberg)` and is marked verified (run against
  Cloudflare R2 Data Catalog).
- **Hasta:** a JSON field that is null in every message of a batch no longer fails the batch.
  It decoded as Arrow `null`, which the contract read as a type mismatch and schema-drift
  checks as a changed column; it now takes the contract's type, else the last batch's.
- **Libra:** `libra diff --help` now lists every fons kind `--source` runs on (postgres,
  mysql, sqlite, duckdb, redshift, trino, presto, snowflake, spark). It named only the first
  four, though Redshift, Trino, Presto, Snowflake and Spark were already supported.

### Documentation

- `docs/fons.md` says which `libra --source` queries appear in the fons audit record (`fons
  log`): only Snowflake, Spark and (new) Iceberg ones, which run through `fons pull`. On the other kinds Libra
  connects with its own driver, so fons does not see them.

## [1.6.0] - 2026-12-22

### Fixed

- **Ballista:** the Spark worker image now includes `hadoop-aws` 3.3.4 and the matching AWS
  SDK bundle. Without them a run with an `s3://` Parquet input failed in the driver because
  Spark had no S3A filesystem; only Iceberg inputs worked.

### Added

- **Hasta: `kafka` source** for Kafka and Redpanda topics (`pip install "de-hasta[kafka]"`).
  Offsets live in the stream checkpoint, not a consumer group, and advance only after the
  sink write. A batch that was written but not committed is re-read over exactly its
  recorded offsets, so it keeps its identity. Offsets removed by retention fail the poll
  with the missing range. Example spec and a synthetic order producer in
  `examples/hasta/`. Kafka is no longer listed as out of scope in
  [docs/08-limits.md](docs/08-limits.md); database-log CDC still is.
- **Ballista local lab** (`packages/ballista/lab/lab.sh up|run|down`): kind, MinIO, an Iceberg
  REST catalog and Spark on Kubernetes on one machine. `run <scale factor>` generates TPC-H
  `lineitem`, runs one transform on DuckDB and on Spark, and checks that TPC-H Q1 over both
  outputs is identical. The nightly `ballista-e2e` workflow runs it at SF0.1.
  See [docs/local-lab.md](docs/local-lab.md).

## [1.5.2] - 2026-12-14

No command, option or output format changed. The repository moved to the GitHub
organization Meerkatia.

### Changed

- Package metadata (Homepage, Repository, Documentation, Changelog) of all 16 packages,
  the READMEs, the link at the bottom of a Libra report and the fons install hint now point
  at `github.com/Meerkatia/...` (#145). Old `KooEric/...` links still redirect.
- The Claude Code and Codex setup in the README and skill guides installs from the shared
  marketplace `Meerkatia/skills` (`de-arsenal@meerkatia`) (#143).

### Documentation

- The start guide offers a sample CSV project run twice to show a repeatable result (#142).
- The README shows the Meerkatia wordmark and the DE Arsenal character (#144).

## [1.5.1] - 2026-12-10

Documentation only. No code, command, option or output changed.

### Documentation

- The README (EN, KO) and the Libra README show a recording of a real `libra diff` run on
  TPC-H, with a link to a walkthrough post (#137). The Libra README uses an absolute image
  URL, so the recording also shows on PyPI.
- The README (EN, KO) and the Libra README show the DE Arsenal and Libra icons (#138).

## [1.5.0] - 2026-12-10

### Added

- `libra diff --engine sqlite --database FILE` runs both queries in SQLite itself, read-only
  (`mode=ro`, `PRAGMA query_only`). SQL written for SQLite or a local copy of Cloudflare D1
  (`julianday()`, `date(x, '-7 days')`, `'weekday 0'`) can now be checked; through DuckDB it
  failed on those functions. A column's type is the type of its first non-NULL value.

### Fixed

- `libra diff` without `--key` now lists each column whose total changed
  (`m_signed_up  total 82 -> 72 (-10)`). Before, a one-row summary such as a funnel showed
  only `rows 1 -> 1` in text and Markdown, though the JSON had the totals.
- Dataset preview now reports both conflicting rows when a repeated Parquet key has
  nanosecond precision. Previously the conflict lookup could fail with a Python traceback.
  Repeated keys are now counted, identical repeats suggest `--distinct`, and conflicting
  repeats show an example pair. Thanks @Tejaa11 (#114).

## [1.4.0] - 2026-12-09

### Added

- `libra diff` accepts model files that build a table from one query (`CREATE TABLE|VIEW ...
  AS SELECT`, `INSERT INTO ... SELECT`): only the query runs, the table is never created.
- `libra diff --arche/--arche-base`: a filter or JOIN condition whose text changed while it
  reads the same column is shown as `changed` (old -> new condition), next to keys that
  appeared or disappeared and next to rows whose values changed. Needs arche runs that record
  condition text (arche after 1.6.0).
- Column totals in the libra report show their change, e.g. `total 4,352,151.30 ->
  4,665,494.62 (+313,343.32)`.

## [1.3.0] - 2026-12-09

### Added

- `augur ask` and `augur eval --provider workers-ai`: Cloudflare Workers AI models through the
  AI Gateway's OpenAI-compatible path, next to Claude and GPT in the same scorecard and
  `augur report`. Default model `@cf/meta/llama-3.3-70b-instruct-fp8-fast`; token in
  `CF_WORKERS_AI_TOKEN` or `CLOUDFLARE_API_TOKEN` (Workers AI Read). Needs `AUGUR_AI_GATEWAY`.
- `libra diff --source` takes fons `snowflake` and `spark` sources (Databricks, serverless
  included). The queries run through the fons binary (`fons pull`), so libra needs no Snowflake
  or Databricks driver, and fons applies the source's policy: such a source is no longer refused
  for having one. Verified on a live Snowflake account and a Databricks serverless workspace.

### Changed

- `augur eval` prints `route=gateway:<name>` or `route=direct`, and `augur ask` prints the
  route on stderr, so a gateway that was meant to be on (for example an unexported
  `AUGUR_AI_GATEWAY`) shows at once. `augur scorecard` keeps enough decimal places that a very
  cheap run no longer reads `$0.0000`.

## [1.2.0] - 2026-12-08

### Added

- `augur scorecard --libra <report.json>` (repeatable) adds a Verification axis from
  `libra diff --format json` reports: how many passed their `--fail-on` conditions, the
  failed conditions, row delta, duplicate keys and schema changes.
- Augur can send its `anthropic` and `openai` calls through Cloudflare AI Gateway
  (`AUGUR_AI_GATEWAY` or `--gateway` on `augur ask` and `augur eval`, token in `CF_AIG_TOKEN`).
  Off by default: without it the calls go to the provider directly, as before. Each call is
  tagged with the run and case id, only metadata is logged unless `AUGUR_GATEWAY_LOG_PAYLOAD=1`,
  and the gateway cache is skipped unless `AUGUR_GATEWAY_CACHE=1`. The eval Parquet gains
  `gateway_log_ids` and `answerable` columns.
- `augur scorecard`: one eval run on four axes (accuracy, safety, cost, reliability) from the
  eval results, the AI Gateway logs (`CLOUDFLARE_API_TOKEN` or `--gateway-logs`) and the fons
  audit record (`--fons-audit`). `--min-accuracy` exits 1 below a rate.

### Fixed

- A fons source whose `policy` limits tables or masks columns is refused instead of read
  around the policy, and a project `.fons/sources.yaml` no longer drops the global file's
  policy for the same source.

## [1.1.0] - 2026-12-08

### Added

- fons sources of kind `redshift`, `trino` and `presto` (Hive through Trino or Presto
  catalogs). `libra diff --source` runs the comparison inside Redshift (read-only session),
  Trino or Presto, with new extras `de-libra[redshift]`, `[trino]` and `[presto]`. The
  Redshift sink and `pugio transfer`'s Redshift source and target accept `from: <fons source>`
  in place of `dsn_env`. See [docs/fons.md](docs/fons.md).
- Sources registered with [fons](https://github.com/Meerkatia/fons) (`sources.yaml`, version 1)
  can be named instead of a connection string: `from: <name>` in a pugio `type: database`
  source (in place of `dialect` and `dsn_env`), `libra diff --source <name>`, and
  `arsenal dataset --postgres-source <name>`. `${VAR}` in a fons URL is read when the source
  is used, so checks and previews need no credentials. New module `arsenal_core.fons`.
  See [docs/fons.md](docs/fons.md).
- `CONTRIBUTING.md` with setup, the checks CI runs, pull request expectations and a policy for
  AI-assisted contributions, plus issue forms (bug, feature) and a pull request template. Both
  READMEs link to it.

### Changed

- `sources.yaml` with a kind this release does not know now loads; the source is refused
  only when used, so a newer fons never breaks de-arsenal.
- The agent guides no longer show install commands. When a CLI is missing they ask the person
  to install it from the README's install table, as the Claude plugin directory asks of plugins
  from organizations that are not Verified. The cron example's DSN uses placeholder credentials.
- The start guide profiles CSV files before `arsenal dataset preview`, and previews UTF-8 copies
  written by `pugio profile --normalize` when a file is cp949 or not comma-delimited. Before, an
  agent given Korean Excel exports reached `arsenal dataset`, which reads only UTF-8, and fell back
  to converting the files itself. It also says `--key` refuses a column that repeats across files.

### Fixed

- libra: the Markdown report's table header names its columns, `Measure` and `Change`, instead
  of leaving them blank. Thanks @MarioZhang420 (#112).

## [1.0.3] - 2026-12-07

A patch release that readies the Claude Code plugin for the Claude plugin directory. One command
is added (`pugio profile`); nothing changes meaning; internal pins stay `>=1.0,<1.1`.

### Added

- `pugio profile FILE` reports a delimited file's encoding, delimiter, header line, columns that
  must stay text, null-like tokens and key candidates, prints a `source:` block, and exits 1 when
  Pugio cannot read the file as it is (`--normalize` writes a UTF-8 comma copy). It is the
  profiler the ingest guide used to run as a bundled script; the portable skill still ships that
  script for hosts without the CLI.
- The Claude Code plugin has an icon.

### Changed

- The Claude Code plugin folder now holds only Markdown, JSON and the icon, as the Claude plugin
  directory requires: the guide manifest moved to `scripts/guides.toml`, and the ingest guide
  runs `pugio profile` instead of a script inside the plugin.

## [1.0.2] - 2026-12-07

A patch release that brings libra into pull requests. No command, option, spec field, exit code,
storage format or state file changes meaning; internal pins stay `>=1.0,<1.1`.

### Added

- A GitHub Action at the repository root (`action.yml`) runs `libra diff` on a PR's changed SQL
  file, writes the report to the job summary and comments it on the PR, editing the same comment
  on later pushes. `fail-on` fails the step. CI runs it against this checkout's libra.
- README quickstart shows the Claude Code plugin install next to the CLI install.

### Changed

- libra: Markdown reports end with a line linking to libra and saying only aggregates left the
  warehouse; the HTML report's footer links to libra. Text and JSON output are unchanged.

## [1.0.1] - 2026-12-04

A patch release that helps people while they use the CLI. No command, option, spec field, exit
code, storage format or state file changes meaning; internal pins stay `>=1.0,<1.1`.

### Added

- `arsenal guide`: says where the current folder stands (no project, not run yet, last run
  succeeded, needs attention) and which commands to run next. Reads only.
- Next-step hints after `arsenal check`, `run`, `status` and `dataset preview/apply`, and on a
  missing `arsenal.yaml` or a bare table name in `arsenal query`. They are `hint:` lines on stderr,
  shown only when stderr is a terminal (`ARSENAL_HINTS=1` forces them on, `ARSENAL_HINTS=0` off);
  stdout and exit codes do not change.
- Tab completion for values: recipe names (`arsenal init`), `query --format`, and file paths for
  `peek` and `dataset preview/apply --files`. Install once with `arsenal --install-completion`.
- `arsenal init` suggests the closest recipe name on a typo.

### Changed

- `arsenal init` no longer prints `cd .` when it scaffolds into the current folder, and lists
  `arsenal check` before `arsenal run`.

## [1.0.0] - 2026-12-04

The first stable release. All 16 packages move to `1.0.0`; internal pins move to
`>=1.0,<1.1`, so upgrade them together. New: **Libra** (`de-libra`), which runs the old and new
version of a SQL query inside the warehouse (DuckDB, Databricks, Snowflake) and reports how the
results differ in aggregate, with likely-cause links to the SQL line (via arche), contract
scoring and an HTML report. Breaking: exit codes are now 0 / 1 / 2 in every tool (see Changed).
State databases are unchanged and need no migration. Upgrade steps:
[docs/upgrade-1.0.md](docs/upgrade-1.0.md).

### Added

- Libra (`de-libra`, new package, CLI `libra`): `libra diff` runs the old and new version of a
  SQL query inside the warehouse and reports how the results differ: row counts, empty and
  duplicate keys, keys on only one side, changed values per column (over keys unique on both
  sides), numeric totals and ranges, and added, removed or retyped columns. Only aggregates come
  back; string values are never returned. The SQL is sent unchanged and refused unless it is one
  query. Engines: DuckDB, Databricks (`de-libra[databricks]`, run against a Databricks Free
  Edition serverless warehouse) and Snowflake (`de-libra[snowflake]`, run against a trial
  account with a programmatic access token). Keys and contract columns match
  case-insensitively, since Snowflake upper-cases unquoted names. `--git REF` compares a file with its committed version,
  `--fail-on 'dup_keys>0'` sets exit 1, and `--format json|markdown` suits agents and pull
  requests.
- `libra diff --arche DIR [--arche-base DIR]` reads an arche run (`columns.json`,
  `changes.json`) and links each difference to the SQL line that likely caused it: changed
  columns to the line that redefined them, new duplicate keys to added JOIN or GROUP BY keys,
  keys appearing or disappearing to filters and JOIN keys. Links are labelled as candidates,
  not proof.
- `libra diff --contract FILE` scores both results against a contract (columns, type family,
  not empty, unique, numeric bounds, accepted values, no extra columns), each rule counted in
  the warehouse; the report grades both sides on Censor's scale and names rules the change
  broke or fixed. `--fail-on 'contract_broken>0'` gates on it.
- `libra diff --html PATH [--notes FILE]` writes an offline HTML report with the report data
  embedded as JSON; notes appear in a box marked as not measured.
- Agent guide `verify` (twelfth guide): run `libra diff` after every SQL edit and report the
  numbers before calling the change done.

### Fixed

- Agent guides: the operate guide said `arsenal run` exits 1 on failure; it exits 2 since the
  exit-code change, so the guide now says non-zero. A new test checks every command, option and
  complete spec example in the guides against the real CLIs and spec models, so a renamed option
  fails CI instead of misleading an agent. The Claude Code plugin version moves to 1.0.0 so
  installed copies pick up the `verify` guide and these corrections.
- Onager: a `compact` or `promote_backfill` that was killed between moving the dataset aside and
  installing its replacement left the dataset directory missing, and every later run failed with
  "dataset directory not found". The next run now restores the dataset from the backup beside it
  (`.<name>.onager-backup` or `.<name>.backfill-backup`) before doing anything else, and removes
  the working copies of dead runs. `compact --dry-run` changes nothing, so it reports the
  interrupted run and asks for a run without `--dry-run`.
- Scutum `FileLock`: a lock left by a killed process blocked every later run until someone
  deleted the file. The lock file now records its owner's process id and host, and a lock whose
  owner no longer runs on the same host is taken over. On Windows, and for an owner on another
  host, the lock still has to be removed by hand; the conflict message now names the owner.
- Pipeline, transform and stream specs: `${VAR}` is now substituted after the YAML is parsed, so
  the value is taken literally. Before, the value was pasted into the YAML text: a secret
  containing ` #` was silently cut at that point (`abc #def` became `abc`), one containing `: `
  or starting with `*` failed to parse, and an all-digit secret became a number and failed
  validation. `${VAR}` inside a YAML comment no longer requires the variable to be set. A
  variable can no longer supply a mapping key or a whole YAML structure; no shipped example
  relied on that.
- Hasta: a stream spec with invalid YAML or invalid UTF-8 now ends with a one-line error instead
  of a traceback.
- `arsenal_core.ratelimit.TokenBucket`: with `burst > 1`, waiting for one token refilled the
  whole burst, so the long-run rate was `burst` times the configured `rps`. No shipped caller
  sets `burst`.

### Changed

- **Exit codes are the same in every tool: 0 ok, 1 the check found a problem, 2 the command
  could not run.** Censor and Vigil already worked this way. `arsenal`, `pugio`, `de-gladius`,
  `de-hasta`, `de-onager`, `de-pilum`, `de-aquila`, `de-ballista` and `de-augur` exited 1 for
  every failure; they now exit 2 for a bad spec, a missing file, an unreachable source, a wrong
  option or a failed run, and keep 1 for the checks listed in
  [docs/exit-codes.md](docs/exit-codes.md) (stale data, a failed pipeline in `arsenal status`,
  an undelivered record in `pilum run`, and so on). A scheduler that fails a task on any
  non-zero exit needs no change. A script that tests for exactly `1` to detect a failed run has
  to test for non-zero.
- `arsenal dataset` error messages and the `recovery` hint in `arsenal dataset status` are in
  English and start with `error:` like every other command; they were Korean.
- The package READMEs of `de-augur` and `de-vigil` are in English.
- Python 3.13 is tested in CI and listed in the classifiers of every package. `de-hasta` and
  `de-ballista` gain classifiers.
- CLI help for `arsenal`, `arsenal dataset`, `pugio`, `gladius` and `augur` is in English
  throughout; it was part Korean. Commands, options and output are unchanged.
- PyPI descriptions of `pugio`, `de-gladius` and `de-augur` are in English. `de-scorpio` and
  `de-scutum` describe what they contain (Scorpio has no lineage; Scutum also has a file lock).
  `de-hasta` and `de-ballista` gain project URLs.
- The package READMEs of `pugio`, `de-gladius`, `arsenal-core`, `de-onager`, `de-scutum`,
  `de-scorpio` and `spatha` are in English and link to GitHub with absolute URLs, so the links
  work on PyPI.

## [0.9.3] - 2026-12-04

Augur's eval grader stops failing correct monthly answers that return `DATE` instead of
`TIMESTAMP`. All 15 packages move to `0.9.3`; internal pins stay `>=0.9,<0.10`. No command,
option, spec field, storage format or state file changes; no migration. Eval scores can rise
for runs that hit this case; rerun `augur eval` to compare with 0.9.2 numbers.

### Fixed

- Augur eval: the grader compared a month truncated to `DATE` (`date_trunc(...)::DATE`) with the
  golden `TIMESTAMP` at midnight as different values and scored the answer `WRONG_RESULT`. A
  time-zone-free timestamp at exactly midnight now equals the same `DATE`. Timestamps with a time
  of day or a time zone, and months formatted as text (`strftime('%Y-%m', ...)`), still differ.
  Regrading the saved 0.9.2 runs moves gpt-6.2-sol on `l4-002` from 0 of 3 to 3 of 3.

## [0.9.2] - 2026-12-04

Augur works again with OpenAI reasoning models. All 15 packages move to `0.9.2`; internal
pins stay `>=0.9,<0.10`. No command, option, spec field, storage format or state file
changes; no migration.

### Fixed

- Augur: OpenAI reasoning models (the `gpt-6` family among them) reject `temperature: 0` with
  a 400, so every `augur ask` and `augur eval` call against them failed. The Chat Completions
  provider still sends `temperature: 0`; when the model rejects it, the request is sent once
  more without it and the model is remembered for the rest of the process, so later calls
  skip the rejected attempt. Models that accept `0` (e.g. `gpt-4o-mini`) keep it. Other 400
  errors stay fatal and are not resent.

## [0.9.1] - 2026-12-03

Follow-ups to the 0.9.0 data egress boundary. Censor's injection scan no longer skips
sensitive columns, and Augur gets back most of the name-literal accuracy that 0.9.0 lost.
The 0.9.0 accuracy numbers published in this file and the upgrade guide are corrected. All
15 packages move to `0.9.1`; internal pins stay `>=0.9,<0.10`. No state file, database or
spec field changes. Re-run `augur index` to pick up the new samples. One default widens
what reaches an LLM prompt: short label columns of small lookup tables (≤ 50 rows) are now
`categorical`, so their values are sent as samples (see Changed). Label one `free_text` or
`sensitive` in `sensitivity.yaml` to keep it out.

### Changed

- Augur keeps up to 20 sample values per `categorical` column, up from 5, in `catalog.json`
  and the prompt. With 5, a 7-product table lost two names, and questions about those
  products had no literal to copy. Re-run `augur index` to pick this up.
- Column classification (`arsenal_core.security.classify`, used by Augur, `arsenal peek`,
  Censor and Pilum): a label column of a small lookup table is now `categorical` instead of
  `free_text`. It must have at most 50 rows, a name ending in a label word (`name`, `nm`,
  `title`, `label`, `category`, `type`, `kind`, `brand`, `model`, `tag`), and only values of
  at most 40 characters and 4 words, every one of them seen. `products.product_name` with 7
  products now gets samples in Augur without a `sensitivity.yaml` entry. Person names stay
  `sensitive` (the name rules run first), and a dataset tagged `pii=true` never gets this
  rule. To keep such a column out of prompts, label it `free_text` or `sensitive` in
  `sensitivity.yaml`. With this and the two Augur changes above, the name-literal eval
  (claude-sonnet-5-5, three runs) scores 5.7 of 8 with no `sensitivity.yaml`, against 1.7
  for 0.9.0 and 4.3 for v0.8.2; the 34 other cases stay at 30.3. The three customer-name
  cases still fail: `customers.name` is sensitive and gets no samples.

### Fixed

- Augur retrieval now matches a multi-word sample value ('Cloud Credits', 'IDE License')
  when every word is in the question. Before, a value was compared with single question
  tokens only, so such a table scored 0, was left out of the prompt, and the model answered
  `UNANSWERABLE`.

- Censor's prompt-injection scan (`--tier standard`) now reads every text column, not only
  those classified `free_text`. A column labelled `sensitive`, whether by `sensitivity.yaml`
  or because one value held a phone number or email, was skipped, so injected text in a
  `memo` column went unreported. Such text still reaches `arsenal query` results and
  `allow_sensitive` dispatches. Projects with injected text in a sensitive column now get
  the `security.injection:<column>` warning; the "nothing found" evidence says "text columns".

## [0.9.0] - 2026-12-03

A data egress boundary: LLM prompts, agent previews, error text and Pilum endpoints now go
through one set of rules in `arsenal_core.security`, and Censor reports what could leave. All
15 packages move to `0.9.0` and internal pins move to `>=0.9,<0.10`. This is a minor because
**Pilum now refuses specs that 0.8 sent** (see Changed). No state file or database changes;
no migration. Upgrade steps: [docs/upgrade-0.9.md](docs/upgrade-0.9.md); what is and is not
covered: README [Security model](README.md#security-model).

### Added

- `arsenal_core.security`: shared `redact`, which masks the secrets a tool holds (and the
  password inside a URL-shaped secret), and `redact_url`, which masks a URL's password and
  query values; URL and DSN passwords are masked this way, not by pattern; secret patterns (AWS,
  GitHub, Slack, `sk-`, `sk-ant-`, private keys) and PII value patterns (email, Korean mobile,
  resident registration number, Luhn-valid card number) in `patterns.yaml`;
  `classify`, which labels a column `sensitive`, `categorical`, `free_text` or `plain` from
  its name (English and Korean), dtype and sample values; project overrides from
  `sensitivity.yaml` in the working directory (`columns: {"*.memo": sensitive}`, keys
  `<dataset>.<column>` with `*` or an fnmatch pattern for the dataset; an unknown label,
  duplicate key or malformed file stops with the file name); `llm_columns` and
  `preview_value` for what may reach an LLM or a preview; prompt-injection phrase detection
  (English and Korean, heuristic).
- `arsenal peek SOURCE [--rows N] [--dataset NAME]`: column types, class, NULL share, min/max
  of `plain` columns and sample rows, with sensitive cells shown as `***`, free text cut at 40
  characters with PII and secrets masked, and injection-looking text replaced by
  `[의심 텍스트 생략: N자]`. SOURCE is a path or glob, or `<file>.duckdb:<table>` (attached
  read-only). `--show-sensitive` is for a person at a terminal. The `ask`, `start`,
  `transform`, `detect` and `trust` agent guides preview rows with it instead of
  `SELECT * ... LIMIT`; aggregates stay on `arsenal query`. Guides ask for 0.9.0.
- `augur index --no-samples` stores no sample values at all.
- Censor security items: `sensitivity.yaml` entries that downgrade a sensitive-named column to
  `plain` or `categorical` (warn, every tier); `--dispatch <spec>` (repeatable) lists each
  Pilum spec's `safety.allow_sensitive` columns (information; needs `de-pilum` in Censor's
  environment, e.g. `uv tool install "de-arsenal[dispatch]" --with de-censor`; a missing path
  is an error);
  with `--tier standard`, sensitive columns per data target (information) and free-text values
  that look like prompt injection (warn in a project, information for a bare dataset).
  Classification reads the first 10,000 rows and, if it fails or times out, reports "not
  classified" without touching data health. Evidence holds column names and counts only.
- `vigil unpack --format clawscan events.jsonl --out <file>.parquet` maps clawscan
  GuardEvents onto the existing `events` columns, with three starter rules (agent secret
  read, `curl|wget ... | sh`, retry after deny in the same session). Bad lines are reported by
  line number only.
- [PL-ADR-6](docs/adr/PL-ADR-6-sensitive-columns.md) records the Pilum decision.

### Changed

- **Pilum (breaking):** `pilum run` classifies every column that would leave (the whole record
  without `body`/`text`, otherwise every `{column}` in `url`, `text`, `delete.url` and a
  nested `body`) from its name, up to 1,000 records (those being sent first) and
  `sensitivity.yaml` (dataset = spec `name`), and stops with exit code 1 before the first
  request when a `sensitive` column is not listed in the new `safety.allow_sensitive`. It
  checks even when nothing would be sent. There is no flag that skips it. `pilum plan` prints
  the same finding to stderr as a warning and exits 0. Fix a refused spec by sending only the
  needed columns with `body`, or by listing the column under `safety.allow_sensitive`.
  Number, date and boolean columns are judged by name only (their values are not matched
  against PII patterns, so a 19-digit id or a 13-digit sequence is not a card or resident
  number), as in Augur, `arsenal peek` and Censor. `pilum plan` shows non-numeric sample keys
  the way `arsenal peek` shows cells, so a sensitive key column prints `***`.
  Rolling back to 0.8 requires removing `allow_sensitive`, which 0.8 rejects as unknown.
- Augur classifies columns at `augur index` and keeps sample values only for `categorical`,
  non-sensitive columns, in `catalog.json` and in the prompt; samples over 100 characters or
  matching a PII, secret or injection pattern are dropped. Datasets tagged `pii=true` in
  Aquila have their free-text columns treated as sensitive. `catalog.json` records a digest
  of `sensitivity.yaml`; `augur ask` warns when the file changed since indexing or the
  catalog predates 0.9. Questions that filter on values of a now-`free_text` column (product
  names, for example) may get less accurate SQL. On eight new name-literal eval cases
  (claude-sonnet-5-5, three runs each) correct answers fell from 4.3 of 8 with v0.8.2 to 1.7
  with 0.9.0: retrieval also matches question words against samples, and without `cust_0xx`
  samples the model answers `UNANSWERABLE` rather than guess a customer name's format.
  Marking `products.product_name: categorical` in `sensitivity.yaml` brought it to 2.7 of 8,
  still below 0.8. The 34 existing cases scored 30.7 (v0.8.2), 30.3 (0.9.0) and 30.0 (with
  the override). These numbers replace the first published ones (0.8 2.0, 0.9 1.3, 34 cases
  30 → 31), which a rerun on the `v0.8.2` tag did not reproduce; details in
  [docs/plans/2026-12-03-augur-eval-rerun.md](docs/plans/2026-12-03-augur-eval-rerun.md).
  The Unreleased fixes above bring the default to 5.7 of 8.
- Hasta, Pilum, the Pugio Redshift sink and Censor's Postgres target mask credentials with the
  shared `redact`. The masked output is a superset of 0.8's: overlapping secrets merge into
  one mask and a URL secret's percent-decoded password is masked too (Pilum and Pugio also
  gain URL-password masking). Censor's literal-secret check uses the shared patterns with
  unchanged evidence text.

### Security

- Augur's repair prompt and `trace.error` no longer carry data values from DuckDB errors:
  quoted literals are masked unless they are catalog or SQL identifiers, then secrets and PII.
- `arsenal peek`, `augur index` and Augur repair/trace errors keep only DuckDB's first line
  and mask quoted values, PII and secrets; `pilum` source errors keep the first line with PII
  and secrets masked. Error text from other commands (`arsenal run`, Gladius, Pugio sources,
  Pilum endpoint responses) can still quote data values; see README Security model.
- PII regexes use bounded quantifiers so a scan stays linear on adversarial input.

## [0.8.2] - 2026-12-01

`arsenal status` now watches transforms, every CLI answers `--version`, and the agent guides
fix two things an agent following them ran into. All 15 packages move to `0.8.2`; internal
pins stay `>=0.8,<0.9`. Nothing existing changes meaning; the new `transforms` key and
`--max-age-seconds` option are additions, and there is no state migration.

### Added

- `arsenal status` lists the transforms in `arsenal.yaml` under `transforms`, so a project
  that reads Parquet directly with Gladius, with no Pugio pipeline, is no longer invisible to
  monitoring. Each Gladius transform reports its output, Parquet file and row counts, last
  success and last failure; a dbt project is listed by name with its run record. A failed
  transform raises the top-level `alert` and exits 1 until its next success.
- `arsenal run` records each transform's outcome in `.arsenal/transform_runs.json`, because
  Gladius keeps no run history for a full transform and a failed run leaves nothing behind. A
  transform run with `gladius run` has no record; its output files' modification time stands
  in for the last success.
- `arsenal status --max-age-seconds <limit>` checks freshness for pipelines and transforms with
  the same Scorpio check as `pugio status --max-age-seconds`, adds a `freshness` block to each,
  and exits 1 when one is stale. There is no default limit; without the flag, pipeline entries
  are unchanged. A pipeline or transform that never ran reports `unknown` and does not alert,
  as in `pugio status`.
- `--version` on every CLI: `arsenal`, `pugio`, `gladius`, `augur`, `aquila`, `ballista`,
  `censor`, `hasta`, `onager`, `pilum` and `vigil`. Each prints `<distribution> <version>`
  (e.g. `de-arsenal 0.8.2`, `pugio 0.8.2`, `de-censor 0.8.2`) and exits 0; `arsenal --version`
  also lists the sibling DE Arsenal distributions it finds installed, one per indented line.
  The shared helper is `arsenal_core.version`. Agents following the guides can now check the
  minimum version with the command itself instead of `uv tool list` or `pip show`.

### Changed

- Agent guides (plugin and generated `AGENTS.md`/Cursor rules), from a local-model agent that
  built a pipeline from them: `ingest` says Parquet needs no collect step (point a transform's
  `input:` at it), `start`, `operate` and `doctor` say a second run collects nothing new while
  a transform without `incremental:` recomputes with equal counts, and the entry point asks for
  0.8.2 and `arsenal --version`.
- README benchmark 7 adds two local models run with `augur eval --provider local` on an M3 Pro:
  Qwen3.8-27B 31/34 and Qwen3-Coder-30B-A3B 26/34.

## [0.8.1] - 2026-12-01

Augur can ask a model running on your own computer, and the agent guides now cover every
pipeline stage and every agent surface. All 15 packages move to `0.8.1`; internal pins stay
`>=0.8,<0.9`. No command, option, spec field or state file changes; no state migration.

### Added

- Augur `--provider local` for OpenAI-compatible servers on the same machine (rapid-mlx,
  `mlx_lm.server`, Ollama, LM Studio). No API key is resolved; `AUGUR_LOCAL_BASE_URL`
  (default `http://localhost:8000/v1`), `AUGUR_LOCAL_API_KEY` (sent only when set) and
  `AUGUR_LOCAL_TIMEOUT` (default 600 seconds) configure it, and `--model` is required. Runs are
  recorded as `local:<model>`, so `augur report` lists local models next to Claude and OpenAI.
  Local requests carry `max_tokens: 1024`; `--provider openai` requests are unchanged.
- Agent guides for every pipeline stage. Four new guides in the `de-arsenal` plugin (0.3.0):
  `evaluate` (Censor), `stream` (Hasta), `dispatch` (Pilum) and `detect` (Vigil); `ask` gains an
  Augur section, `transform` a Ballista section and `operate` the Aquila catalog commands. Every
  guide now ends with a `## Done when` section of checkable outcomes (exit codes, row counts).
- `scripts/build_skill.py` builds every agent surface from the same guides: the Agent Skill ZIP,
  `AGENTS.md` with the unpacked skill under `.agents/skills/de-arsenal/` (Codex, Cursor,
  Copilot, local-model agents), and Cursor rules under `.cursor/rules/`. `guides.toml` maps each
  guide to its stage and packages; `build_skill.py --check`, now in CI, fails when a package has
  no guide, a guide is unlisted, lacks `## Done when`, or is longer than 250 lines.

## [0.8.0] - 2026-11-30

A 15th package, Vigil (`de-vigil`, experimental), runs detection rules over a normalized
security-log table and reports which ATT&CK techniques have no rule. All 15 packages move to
`0.8.0` and internal pins move to `>=0.8,<0.9`, so upgrade them together. No existing command,
option, spec field or state file changes, and there are no state migrations. Upgrade steps:
[docs/upgrade-0.8.md](docs/upgrade-0.8.md).

### Added

- Vigil (`de-vigil`, new package). A detection rule is one YAML file: metadata (severity,
  ATT&CK technique ids, log source), one `SELECT` over the table `events`, and fixture cases.
  Rule SQL runs on an in-memory copy of `events` with external access switched off, so a rule
  cannot read files or the network. A rule that is not a single `SELECT`, names a column
  `events` lacks, or does not return `event_id` is rejected when it is loaded.
- `vigil test` runs every rule against its own cases. A case is one event or a list of events
  evaluated together, so correlation rules can be tested. A rule without at least one `match`
  and one `no_match` case fails.
- `vigil run --events <glob|dir> --out <dir>` runs the rules over a Parquet lake and appends
  alerts as Parquet. An alert is identified by a hash of the rule id and the event id, so
  running again over the same lake adds nothing. `--fail-on <severity>` exits 1 when a new
  alert at or above that severity is recorded.
- `vigil coverage` lists the ATT&CK techniques that have no rule, against a packaged list of
  20 IaaS techniques (ATT&CK v20), and with `--events` the NULL ratio of each `events` column
  the rules read and the last event time per log source. `schemas/vigil-coverage.json` is the
  JSON Schema of its stdout; `schemas/vigil-rule.json` is the schema of a rule file.
- `vigil unpack <dir> --out <file.jsonl>` turns CloudTrail log files (`{"Records": [...]}`,
  plain or gzip) into JSONL that Pugio's file source reads, one `{"raw": "..."}` line per
  event. Files under `CloudTrail-Digest` are skipped.
- Recipe `cloudtrail-detect` (`arsenal init cloudtrail-detect`): collect and transform specs
  that build `events` from CloudTrail events, a synthetic 40-line sample, and five rules
  (root console login, console login without MFA, CloudTrail logging stopped or changed, an
  access key followed within an hour by an administrator policy, and a change to S3 exposure
  settings). `de-arsenal` does not depend on `de-vigil`; the recipe ships files only.
- Vigil exit codes: 0 ok; 1 a rule test failed, a rule errored during `run`, or `--fail-on`
  matched; 2 a usage or input error.

### Known limits

- Vigil is batch only and loads `events` into memory. Two `vigil run` processes writing to the
  same `--out` at once can record an alert twice. Rule SQL has no memory limit or timeout.
- The only log source is CloudTrail management events. The reference technique list is
  hand-picked, not the full ATT&CK matrix.
- Vigil is experimental: the rule file format, the alert columns and the coverage report can
  change in 0.x.

## [0.7.3] - 2026-11-27

Blank cells in CSV string columns now load as NULL. All 14 packages move to `0.7.3`; internal
pins stay `>=0.7,<0.8`. No state migration.

### ⚠️ Upgrade notes

- A blank cell in a CSV string column used to land as `''` and now lands as NULL, the same as
  numeric columns already did. Quoted empties (`""`) and any custom `null_values` token (such
  as `N/A`) become NULL in string columns too. `"NA"` is still data. A transform or query that
  matched `''` (for example `filter: "id <> ''"`) no longer needs to; one that counted `''`
  as a value now sees NULL. Data already loaded is not rewritten.

### Fixed

- Pugio's file source loads blank CSV cells in string columns as NULL, so `validate:
  not_null` and Censor's NULL checks now catch them. pyarrow applies `null_values` to string
  columns only when `strings_can_be_null` is set, so these cells passed both checks as `''`
  (#62).

### Changed

- When a CSV column has leading zeros (zip codes, employee numbers), Pugio reuses the text
  column it read for that check instead of parsing the whole file a third time (#62).

## [0.7.2] - 2026-11-26

Aquila stops raising false contract alerts on Parquet datasets. All 14 packages move to
`0.7.2`; internal pins stay `>=0.7,<0.8`. One state migration: `aquila.db` v3 → v4.

0.7.1 was tagged but never published to PyPI (its release run was cancelled), so this is the
first release with the 0.7.1 changes below. Upgrading from 0.7.0, read both sections.

### ⚠️ Upgrade notes

- The first Aquila command after upgrading migrates `.arsenal/aquila.db` from v3 to v4 (a new
  `null_counts` table; nothing is rewritten). The migration is one way: Aquila 0.7.0 and
  older refuse a v4 catalog ("newer than this Aquila"). To go back, restore a copy of
  `aquila.db` taken before the upgrade, or delete it and run `aquila scan` again.
- Run `aquila scan` once after upgrading so the null counts are recorded. Until then a NOT
  NULL column has no statistics and raises no finding.

### Fixed

- Aquila no longer reports false contract findings on Parquet datasets, so `arsenal status`
  stops raising `alert: true` for data that meets its contract. A NOT NULL column is now
  judged by the null counts in the newest file's footer statistics, because Parquet marks
  every field nullable. A column with no statistics raises no finding. A `timestamp[s]`
  contract accepts a stored `timestamp[ms]` (same time zone), because Parquet has no seconds
  unit. A different base type, another timestamp unit, or real nulls in a NOT NULL column are
  still reported. Null counts go into a new `null_counts` table (`aquila.db` v4, migrated on
  open) and never create schema versions.

## [0.7.1] - 2026-11-26

Censor gains the Standard tier (run state and data), dataset audits without a project, and
a quick-tier warning for a pipeline that has stopped writing. All 14 packages move to
`0.7.1`; internal pins stay `>=0.7,<0.8`. No state migrations. Censor stays experimental.

### ⚠️ Upgrade notes

- `censor audit` (and `arsenal eval`) on the quick tier now runs `operability.freshness`.
  A project whose newest output is older than a week, or than `--max-age-hours`, gets a
  warning and can score a lower grade than under 0.7.0.
- `censor audit` exits 2 instead of 1 when `arsenal.yaml` cannot be read, and
  `censor report` exits 2 instead of 0 for a directory that does not exist. CI that reads
  these exit codes needs updating.

### Added

- Censor catches a stopped pipeline on the quick tier: `operability.freshness` compares each
  pipeline's newest output file time (or its state file, for a remote sink) with
  `--max-age-hours`, or a week when none is given, and warns past it. It reads file times
  only. The quick tier now accepts `--max-age-hours`.

- Censor Standard tier: `censor audit [DIR] --tier standard` also reads run state and data,
  and scores three more dimensions. Reliability: failed or quarantined units, the share of
  rows set aside by validation, whether output remains after a failure. Freshness: the last
  completed unit, the `arsenal dataset` publication state, and whether a limit is set
  (`--max-age-hours`). Data health: row count, key uniqueness and NULLs, NULL ratio per
  column, and the period a time column covers. A pipeline that never ran is not scored.
- Censor audits a dataset without a project: `--files GLOB`, `--duckdb FILE --table T`, or
  `--table T --postgres-dsn-env VAR`, with `--key` and `--time-column`. The DSN is read from
  the named variable and never printed.
- Scale guard: data over 2,000 files, 5 GB or 50 million estimated rows is not profiled; the
  report and stderr say how to narrow it with `--sample`, `--since` or `--full`.
  `--memory-limit` (default 4GB) and `--timeout` (default 120 seconds per query) bound a read.
- The report gains `sample`, `since` and `notices` (`schema_version` stays 1), and the
  Markdown report a "Scale and sample" section.
- `arsenal_core.errors.MissingEnvError` (a `FatalError`) for a spec that names an unset
  environment variable.

### Changed

- Censor reads only: run state is read from a copy under `.arsenal/censor/tmp/`, DuckDB files
  and Postgres are attached read-only. Nothing is written outside `.arsenal/censor/`
  (DuckDB downloads its `postgres` extension once into `~/.duckdb/extensions`).
- `censor audit` exits 2 when `arsenal.yaml` cannot be read (it was a failed check, exit 1),
  and `censor report` exits 2 for a directory that does not exist (it printed nothing, exit 0).
- `arsenal eval --help` shows the options it forwards to `censor audit`.

### Fixed

- Censor Standard: `--max-age-hours` was ignored for a project target, so a pipeline past its
  limit still passed `freshness.last_success`. With no limit, a last success older than a week
  now warns instead of passing.

- Censor: a save that fails part-way no longer leaves a `runs/<id>.parquet` without its JSON;
  two audits of one project at the same time no longer share a temp file; a commented-out
  `schedule` in a DAG file no longer counts as a schedule.

## [0.7.0] - 2026-11-25

A 14th package, Censor (`de-censor`, experimental), audits a project from its files and
grades it. All 14 packages move to `0.7.0` and internal pins move to `>=0.7,<0.8`, so
upgrade them together. No existing command, option, spec field or state file changes,
and there are no state migrations. Upgrade steps: [docs/upgrade-0.7.md](docs/upgrade-0.7.md).

### Added

- Censor (`de-censor`, new package): `censor audit [DIR] --tier quick` grades a DE Arsenal
  project from its files alone, without running it. Five dimensions are scored 0-10 and
  combined into a 0-100 score and a grade (A+ to F): correctness (the manifest and every
  spec load and compile, as in `arsenal check`), quality guards (`validate`,
  `on_violation`, key rules, `schema_drift`, `contract`), security (literal secrets in
  spec files), operability (README, a schedule, lineage) and agent readiness (CLAUDE.md,
  the de-arsenal plugin, a deny rule for `.arsenal/`, a secret-scan hook). A literal
  secret or a spec that does not load caps the grade at C. Every failed check names its
  evidence and a fix; a secret's value is never printed.
- `censor report` lists saved runs and `censor compare <a> <b>` shows the checks whose
  status changed. Each audit is saved under `.arsenal/censor/` as JSON, Parquet (one row
  per check, queryable with `gladius query`) and a Markdown report (`--lang en|ko`).
- `arsenal eval` runs `censor audit` with the same arguments. It needs `de-censor`
  installed (`pip install de-censor`); `de-arsenal` does not depend on it.
- `schemas/censor-report.json`: the JSON Schema of the report `censor audit` prints to
  stdout. Exit codes: 0 no failed check, 1 at least one, 2 Censor could not run.

## [0.6.17] - 2026-11-25

Augur's read-only guard is enforced by the DuckDB parser and a sandboxed connection
instead of a first-word regex. All 13 packages move to `0.6.17`; internal pins stay
`>=0.6,<0.7`. No state migrations.

### Security

- Augur: the read-only guard no longer trusts the first word of the generated SQL.
  `is_select()` now parses with DuckDB and accepts exactly one SELECT statement, so
  `-- comment` + `COPY`, `SELECT 1; COPY ...`, `EXPLAIN ANALYZE COPY ...` and comment +
  `ATTACH` are rejected as `NON_SELECT` (all four wrote files in 0.6.16). Generated and
  golden SQL now run on a connection limited to the catalog's folders
  (`allowed_directories`, `enable_external_access=false`, locked configuration, no
  extension auto-install), so files outside the lake and `https://` paths fail with a
  Permission Error. `de-augur` now requires `duckdb>=1.3`.

## [0.6.16] - 2026-11-25

Augur works with Claude 5.x models (0.6.15 sent `temperature`, which they reject
with a 400), and `pugio transfer` arrives as an experimental command. All 13 packages move
to `0.6.16`; internal pins stay `>=0.6,<0.7`. No state migrations.

### Added

- `pugio transfer run|status` (experimental): a Hive or Redshift query is exported by the
  source engine straight to S3 as Parquet (`INSERT OVERWRITE DIRECTORY` / `UNLOAD`), then
  copied into Redshift with `COPY`, so large results never pass through `pugio`. `split`
  cuts the query into date or integer ranges that are loaded and resumed one at a time; a
  unit whose load failed reuses its export on the next run. `target.mode` is `replace`
  (swap the range) or `merge` (swap by key). Before exporting, the query's column names
  and type families are compared with the target table's, position by position, because
  COPY loads Parquet by position (`check_types: false` compares names only,
  `check_columns: false` turns both off). `--start`/`--end` narrow the split for one
  run; `examples/transfer/airflow/` runs a transfer as a daily Airflow 3 DAG that way. New
  extra `hive` (`impyla`). See `examples/transfer/`.

### Changed

- Augur's default Anthropic model is now `claude-sonnet-5-5` (was `claude-sonnet-4-6`).
  `--model` still overrides it.

### Fixed

- Augur no longer sends `temperature` to the Anthropic API. Claude 5.x models reject the
  parameter with a 400, so every `augur ask` and `augur eval` call against them failed on
  the first request.

## [0.6.15] - 2026-11-24

Installing `de-arsenal` now also puts `pugio` and `gladius` on PATH. All 13 packages move
to `0.6.15`; internal pins stay `>=0.6,<0.7`. No state migrations.

### Fixed

- `uv tool install de-arsenal` (and pipx) put only `arsenal` on PATH, so `pugio status` and
  `gladius compile`, which the docs use, were "command not found". `de-arsenal` now declares
  the `pugio` and `gladius` commands too. They run the same CLIs as before and stay
  available as `arsenal collect …` and `arsenal transform …`. With pip, uninstalling
  `de-arsenal` alone also removes those two command files; reinstall `pugio` or
  `de-gladius` if you keep using them without it.

## [0.6.14] - 2026-11-24

Fixes from testing 0.6.13 against an internal repository: simultaneous first runs, a
renamed column slipping past `schema_drift: block`, and `split` rows not raising the
alert. All 13 packages move to `0.6.14`; internal pins stay `>=0.6,<0.7`. No state
migrations.

### ⚠️ Upgrade notes

- With `on_violation: split`, `arsenal status` now exits 1 while rows sit in the DLQ
  (`rejected_rows` > 0). Retry or delete the reviewed DLQ files to clear it.
- With `schema_drift: block` (or `warn`) on a file source, a run now fails (or warns)
  when its files do not all have the same columns. Before, only the first file of a run
  was compared. Folders that mix layouts on purpose need `allow`, or one pipeline per
  layout.

### Fixed

- Two runs started at the same instant on a fresh project no longer crash in the collect
  step with `FileNotFoundError` from `register_stream_writer`. Both wrote the same
  temporary file, so the second rename found nothing. Each process now uses its own
  temporary file, and a registration another process finished first is accepted.
- `schema_drift: block` now catches a column added, removed or renamed in any file of a
  run, not only the first one. Before, a renamed column in a file read after another new
  file loaded silently and `arsenal status` exited 0. File sources only; within a run each
  file is compared with the first, and `warn` logs the difference.
- Rows that `on_violation: split` set aside now raise the alert. The unit is `done`, so
  `arsenal status` reported `alert: false` while rows sat in the DLQ. Its `pipelines`
  block has a new `rejected_rows` count and alerts while it is above 0; `pugio status`
  prints `rejected_rows: N`. `pugio dlq retry` after fixing the source, or deleting the
  reviewed DLQ files, clears it.
- A drift error on a column that was just pinned in `source.column_types` now says what
  to do: files loaded before the pin keep the old type in the output, so the state file
  and the output must be deleted and everything reloaded. The error itself is unchanged:
  accepting the new type would mix two types in one column.

## [0.6.13] - 2026-11-24

Two fixes from testing 0.6.12: overlapping runs no longer crash in the transform step,
and deleting a file that failed to load clears the alert. All 13 packages move to
`0.6.13`; internal pins stay `>=0.6,<0.7`. No state migrations.

### ⚠️ Upgrade notes

- A unit can now be in the new state `withdrawn`. `pugio status` prints it as
  `withdrawn: N` and `arsenal status` counts it under `units` without raising an alert.
  A script that expects only `done`, `failed`, `quarantined`, `pending` and `running`
  should accept it.
- A transform leaves a `<output>.lock` file next to its output directory (for example
  `data/clean.lock`). It is empty and safe to ignore; do not delete it while a run is
  going.

### Fixed

- Two `arsenal run` (or `gladius run`) processes that reach the same transform together
  no longer crash with `FileNotFoundError: 'data/clean.tmp'`. The collect step already
  let only one run through, but once it was done both went on to the transform and shared
  its temporary directory. A transform now holds an OS lock on `<output>.lock` for the
  whole run; the second one stops with "transform ... is busy". The lock is released
  when its process exits, `kill -9` included, so a crash never leaves it behind.
- Deleting a file that failed to load now clears the alert. The failed (or quarantined)
  unit stayed `failed` until a file with the same name loaded, so `arsenal status` kept
  exiting 1. After a run that reads the whole folder without a failure, such units become
  `withdrawn`, keeping their last error; a file that comes back under that name is loaded
  again. With `detect_changes`, the same applies to the old content of a file that was
  replaced.

## [0.6.12] - 2026-11-24

`arsenal status` now watches the batch pipelines under `pipelines:`, and two runs started
together on a fresh project no longer crash while creating the state database. All 13
packages move to `0.6.12`; internal pins stay `>=0.6,<0.7`. No state migrations.

### ⚠️ Upgrade notes

- `arsenal status` now exits 1 when a pipeline under `pipelines:` has `failed` or
  `quarantined` units. A script that ran it only for its output and stops on a non-zero exit
  (`set -e`, a CI step) will now stop there. It does not check how old a pipeline's last
  success is; keep `pugio status <spec> --max-age-seconds <n>` for that.

### Fixed

- `arsenal status` now reports the batch pipelines listed under `pipelines:` in a new
  `pipelines` block (unit counts, last completion). A pipeline with `failed` or
  `quarantined` units raises `alert` and exits 1. Before, only streams, distributed runs,
  datasets and the catalog were checked, so a failed collect still printed `alert: false`.
  A pipeline that has never run reports `never-run` and gets no state file.
- Two runs started at the same moment on a fresh project no longer crash with
  `sqlite3.OperationalError: database is locked` (or `table ... already exists`) while
  creating the state database. Switching the new file to WAL is retried, each migration
  re-reads the schema version under its write lock, and a lock that never clears becomes
  a one-line "state database ... is busy" error. The second run then gets the usual
  "pipeline ... is busy" message or skips the units the first one finished.

## [0.6.11] - 2026-11-23

DuckDB 2.0 compatibility: a fresh install resolves DuckDB 2.0, and 0.6.10 printed a
`UserWarning` on every Postgres publish with it. All 13 packages move to `0.6.11`; internal
pins stay `>=0.6,<0.7`. No state migrations.

### Fixed

- A fresh install resolves DuckDB 2.0, which the lock file had not been testing. With it,
  `arsenal dataset apply --postgres-table` and the postgres/mysql `DatabaseSource` printed
  `UserWarning: Arrow output on a DB-API result makes an extra copy of the rows` on every run.
  They now read through a relation, which also avoids that extra copy.
- `gladius query`, `arsenal query` and `augur report` render their table on a connection of
  their own instead of DuckDB's process-wide default one, which DuckDB 2.0 refuses to reuse
  while an earlier result on it is unfinished.
- CI runs the suite once more on the newest versions our dependency ranges allow
  (`latest-deps`, on every PR and weekly), not only on the versions pinned in `uv.lock`.

## [0.6.10] - 2026-11-23

`arsenal dataset` can publish a reviewed snapshot to a Postgres table as well as to
`.arsenal/dataset.duckdb`. All 13 packages move to `0.6.10`; internal pins stay `>=0.6,<0.7`.
No state migrations.

### Added

- `arsenal dataset apply --postgres-table schema.table --postgres-dsn-env VAR` also publishes the
  snapshot to a Postgres table, so others can query a reviewed ledger in the company database.
  The table's rows are replaced in one transaction (DELETE + INSERT), so views and grants on it
  survive and readers see the previous snapshot until commit. A Postgres failure fails the apply
  and the DuckDB publication rolls back with it. The schema is never created, and an existing
  table with other columns or types is refused. Later runs reuse the saved target. Needs the
  `postgres` extra.

## [0.6.9] - 2026-11-23

Fixes from running DE Arsenal against Excel ledgers at work: `arsenal dataset` reads Excel,
the file source accepts `.xlsb`, and a wrong database password stops at once instead of
retrying. All 13 packages move to `0.6.9`; internal pins stay `>=0.6,<0.7`. No state
migrations.

### Added

- `arsenal dataset` reads Excel workbooks (`.xlsx`, `.xlsm`, `.xlsb`, `.xls`). The first sheet
  is read as text, like CSV, so leading zeros and whole numbers compare as they look in Excel.
  `~$` lock files that Excel leaves beside an open workbook are skipped. Install the new
  `excel` extra: `uv tool install "de-arsenal[excel]"`.
- The file source auto-detects `.xlsb` and `.xlsm` workbooks as Excel. The `excel` extra
  (fastexcel) already read them, but the suffix check refused them first.

### Fixed

- `examples/real-world/d1-snapshot/d1_snapshot.py` read each page from the start of the table.
  Its paging predicate could not use the key index, so an export of n rows cost about
  n × pages / 2 row reads at D1 instead of n. It now seeks by key and prints the request and
  row-read counts D1 reports. Measured on a 105,484-row table: 106 requests, 105,484 rows read.
- A postgres or mysql `DatabaseSource` with a wrong password, a rejected `pg_hba.conf` entry,
  or a missing database or role now fails at once with a fatal error. DuckDB raises these as
  IO errors, so they used to be retried until the backoff ran out.

## [0.6.8] - 2026-11-22

A fix for JSONL snapshots found on a production Cloudflare D1 table, and an example for
publishing a D1 table. All 13 packages move to `0.6.8`; internal pins stay `>=0.6,<0.7`.
No state migrations.

### Fixed

- `arsenal dataset` no longer refuses a JSONL snapshot because a column is NULL in every row.
  JSON types are inferred from values, so such a column arrived with a placeholder type and the
  apply failed as a schema change although only values had changed. The column now takes the
  published type (or, when the published column was the empty one, the incoming type), and the
  difference is reported as updated rows. The same applies between the files of one snapshot.
  A column that has values on both sides and different types is still refused.

### Added

- `examples/real-world/d1-snapshot`: a read-only script that writes a Cloudflare D1 table as a
  snapshot for `arsenal dataset`, with the record of a run against a production table.

## [0.6.7] - 2026-11-22

- Preview and publish CSV, JSONL and Parquet snapshots with `arsenal dataset`.
  Saved rules support key-based comparisons, event-time ranges and freshness checks.
  A failed apply retains the last successful publication.
- Aquila discovers dataset publications and renders the current output and latest
  attempt separately in JSON and Mermaid lineage. Opening an Aquila catalog
  upgrades its schema to v3. Back up the catalog before opening it if you need to
  use it with an older Aquila release.
- Build the portable Agent Skills ZIP with `python3 scripts/build_skill.py`.
  The Claude plugin and portable skill share the collection and operations guides.


## [0.6.6] - 2026-11-22

A check for hand-edited specs, a freshness check that fails when it should, and agent skills.
All 13 packages move to `0.6.6`; internal pins stay `>=0.6,<0.7`. No state migrations.

### ⚠️ Upgrade notes

- `pugio status --max-age-seconds` now exits 1 when the pipeline is stale. A script that ran it
  only for its output and stops on a non-zero exit (`set -e`, a CI step) will now stop there.

### Added

- `arsenal check` validates `arsenal.yaml` and every pipeline and transform it lists, reports all
  broken files in one pass and exits 1 if any are invalid. It runs nothing and writes nothing.
  A file source whose path matches no files is reported as a warning.
- Agent skills plugin under `plugins/de-arsenal` (`start`, `ingest`, `transform`, `ask`, `trust`,
  `operate`, `doctor`) with a marketplace manifest.

### Fixed

- `pugio status --max-age-seconds` exits 1 when the pipeline is stale. It printed the alert and
  exited 0, so a scheduled freshness check never fired. `examples/deploy/README.md` already
  described the exit code as 1.

## [0.6.5] - 2026-11-18

Two ways to make a pipeline's output readable from Trino. All 13 packages move
to `0.6.5`; internal pins stay `>=0.6,<0.7`. No state migrations and no change
to existing behaviour.

### Added

- **Iceberg sink** (`type: iceberg`, `pugio[iceberg]` / `de-arsenal[iceberg]`,
  experimental), written with pyiceberg to any catalog it supports (REST, Glue,
  Hive, SQL). With `merge_key`, rows are upserted; without it, batches are
  appended and a batch already committed for the same unit is not appended
  again. The table is created from the first batch and later columns are added
  to it. Tested against real Iceberg tables (SQLite catalog, local warehouse);
  not verified against a REST or Glue catalog, S3, or Trino itself.
- **`pugio ddl <spec>`** prints `CREATE TABLE ... WITH (external_location,
  format = 'PARQUET')` for a Trino Hive external table over a Parquet sink,
  from the schema the pipeline last recorded. It prints only; the statement has
  not been run against Trino.

## [0.6.0] - 2026-11-18

Minor release: a 13th package, **Pilum** (`de-pilum`, experimental reverse ETL),
three more fixes for input that used to be lost or accepted without a word, and
a first-run path that works as the README prints it. All 13 packages move to
`0.6.0`; internal pins move to `>=0.6,<0.7`. No state migrations: StateStore
stays v3 and `aquila.db` stays v2. Upgrade steps: [docs/upgrade-0.6.md](docs/upgrade-0.6.md).

### ⚠️ Upgrade notes

- **A file source whose `path` matches no files is now an error.** It used to
  finish with `fetched=0`. Set `source.allow_empty: true` for a drop folder that
  is sometimes empty.
- **CSV columns with leading zeros now load as strings.** A column holding
  `02139` or `007` was inferred as an integer and stored as `2139` and `7`. If
  such a column really is numeric, pin it: `column_types: { seq: int64 }`.
  Downstream `cast` steps and Postgres/DuckDB sink tables built on the old
  integer type need the same decision.
- **Pugio warns when files of one run disagree on a column's type**, and fails
  the run under `schema_drift: block`. Pin the type with `source.column_types`.
- **The Postgres sink stores a timestamp without a time zone as `timestamp`**
  instead of refusing it. Timestamps with a zone are `timestamptz` as before.
- **Status labels changed.** Onager, Scutum, Scorpio and Spatha are listed as
  beta instead of stable. No code or API changed with the label.

### Added

- **Pilum** (`de-pilum`, `pilum` CLI, `de-arsenal[dispatch]`): sends records
  from a Parquet dataset or a DuckDB query to an HTTP endpoint or a Slack
  webhook, and sends each change once. `insert` / `upsert` / `mirror` modes, a
  per-dispatch ledger written only after a 2xx, idempotency-key header,
  retry with backoff, a dead-letter queue with `replay`, a first-run size limit
  and a delete-share limit. Delivery is at-least-once unless the endpoint
  deduplicates on the idempotency key. The ledger is its own SQLite file, not a
  StateStore migration (PL-ADR-3). Not included: bulk requests, OAuth refresh,
  `arsenal run` integration. See [packages/pilum/README.md](packages/pilum/README.md).
- **Redshift sink** (`type: redshift`, `pugio[redshift]` / `de-arsenal[redshift]`,
  experimental): staged delete + insert on `merge_key` in one transaction.
  `load: insert` sends multi-row INSERTs; `load: copy` stages each batch as
  Parquet under `staging_path` and loads it with `COPY` and an IAM role. Not
  verified against a live cluster: the insert path is tested on PostgreSQL, the
  copy path through the statements it issues. Pipelines only, not streams.
- **`validate.on_violation: split`**: load the rows that pass and write only the
  failing rows to the DLQ. `quarantine` sets a whole page or file aside, so data
  with a few bad rows in every unit loads nothing (NYC taxi 2024 Q1: 1.2% bad
  rows, 0 of 9.55M rows loaded). The unit is `done`; `pugio run` reports
  `rejected_rows` and `pugio dlq list` shows what was set aside. The default
  stays `quarantine`.
- `source.column_types` for `type: file` (CSV): pin a column to `string`,
  `int64`, `float64`, `bool`, `date` or `timestamp`.
- `source.allow_empty` for `type: file`.
- `pagination.stop_on: empty_page` for `offset` and `page` modes. The default,
  `short_page`, stops at the first page with fewer than `size` rows; if the
  server caps its page size below `size`, that is the first page. `empty_page`
  costs one extra request and does not depend on the cap.
- `source.detect_changes` for `type: file`: also key a file on its content, so
  a file that is overwritten under the same name (a daily `export.csv`) is
  ingested again. Off by default, where a file is ingested once by its path.
  Refused with a Parquet sink, which would keep both versions.
- `examples/deploy/`: a GitHub Actions workflow, a crontab line and a
  Dockerfile for running a project on a schedule, each keeping the state
  directory and posting to Slack on failure. Syntax-checked only.
- Tests that need Postgres use an existing server when
  `ARSENAL_TEST_POSTGRES_URL` is set (one fresh database per test module), so
  they run where Docker does not.
- **Augur works with OpenAI-compatible APIs.** `--provider openai` reads
  `OPENAI_BASE_URL` (the OpenAI SDK convention), so Gemini, Groq, OpenRouter or a
  local server can run `augur ask` and `augur eval`. The key stays in
  `OPENAI_API_KEY`.
- `docs/11-real-data-experiments.md` and `experiments/real-data/`: results and
  reproducible specs from running the tools on real APIs and data.
- The `csv-cleanup` recipe ships `input/sample.csv`, so `arsenal init
  csv-cleanup && arsenal run` works without adding data.
- `docs/adr/` PL-ADR-1..5, `docs/README.md` (index of the design documents),
  `schemas/dispatch.json` and its generated reference.

### Fixed

- **`arsenal init csv-cleanup` followed by `arsenal run` failed** with a raw
  DuckDB `IO Error` and left an empty `data/clean.tmp` directory: the recipe had
  no input and the collect step reported success with zero rows.
- **A CSV with a date, a naive timestamp, a small integer or an all-empty
  column could not be loaded into Postgres** (`unsupported arrow type`). The
  sink now maps `date`, `time`, `timestamp`, `smallint`/`integer`, `real`,
  `numeric`, `bytea`, and creates an all-empty column as `text`.
- A transform whose input has no Parquet files now says which input is empty
  instead of printing the compiled SQL, and removes its temporary directory.

### Changed

- The READMEs are rewritten around what the tools do and what has been
  measured. Design-document links moved to `docs/README.md`.
- `arsenal init` copies a recipe's subdirectories, not only its top-level files.

## [0.5.3] - 2026-11-18

Patch release: two silent data-loss bugs found by running the tools against
real data (the GitHub API and the public airport-codes CSV). Neither raised an
error. All 12 packages move to `0.5.3`; internal pins stay `>=0.5,<0.6`. No
state migrations.

### Fixed

- **The `github-issues` recipe collected only its first page.** The recipe,
  `examples/github-issues.yaml` and the Pugio README used
  `mode: offset, param: page`. Offset mode sends `0, size, 2×size, …`, so a
  page-numbered API was asked for page 0 and then page `size`, and the run
  reported success after one page (6 of 21 issues in a real run with
  `per_page=5`). They now use `mode: page`.
- **CSV cells reading `NA` could turn into nulls.** The file source used
  pyarrow's default null tokens (`NA`, `N/A`, `null`, …). When every value of
  a column in one file was such a token, the column was inferred as type
  `null` and the values were lost, so the same data loaded differently
  depending on how it was split into files (39,842 North American airports lost
  their `continent` when the CSV was split by continent). Only an empty cell
  is null now.

### Added

- `source.null_values` for `type: file`: the CSV cell values read as null
  (default `[""]`). Set `["", "NA", "N/A"]` to restore the old tokens for a file
  that really uses them as null markers.

### ⚠️ Upgrade notes

- **`mode: offset` with a page-numbered `param`** (`page`, `page_number`,
  `pageNo`, …) is now a spec validation error that points at `mode: page`.
  Such a spec was already skipping pages.
- **CSV columns holding `NA`/`N/A`/`null` now load those as strings.** A numeric
  column that used `NA` for missing values becomes a string column unless
  `null_values` lists the token.

## [0.5.2] - 2026-11-17

Patch release: two correctness fixes (a Pugio run racing Onager compaction, a
Hasta token rotation duplicating a batch), continuous Hasta polling, and the
Aquila follow-ups. All 12 packages move to `0.5.2`; internal pins stay
`>=0.5,<0.6`. The only state change is `aquila.db` v1 → v2, migrated in place
on first open; pipeline state DBs are untouched.

### ⚠️ Upgrade notes

- **Hasta streams with `headers` get a new revision once.** Header values (tokens)
  are no longer part of the revision, so the first run after upgrading plans
  batches under new identities. Let each such stream commit its in-flight batch
  first (`hasta checkpoint show` reports no `planned` batches), then upgrade.
- **A Pugio run now refuses to start while another run of the same pipeline, or
  an Onager compaction of its Parquet output, holds the pipeline lease.** A
  hard-killed run's lease expires within 60 seconds.

### Added

- Hasta `cursor.on_null: last_event_id`: a feed that answers `next: null` when
  caught up is polled continuously from the last committed event id instead of
  ending for good. Empty caught-up polls share one ledger row.
- Aquila warns when two specs write the same location; drops the edges and
  contracts of spec files deleted from a scanned directory (`aquila.db` v2,
  migrated in place); and, opt-in, records remote Parquet footers (`--remote`)
  and every schema of Iceberg tables (`--iceberg-uri`, `de-aquila[iceberg]`).
- `docs/adr/` with AQ-ADR-1..4.

### Fixed

- **Onager could compact a Pugio Parquet sink mid-run** (Hasta streams were
  already fenced). Pugio runs now hold a heartbeat-renewed pipeline lease and
  register as writers of their local Parquet sink.
- **Rotating a Hasta API token could duplicate a batch.** The revision included
  substituted header values, so a written-but-uncommitted batch replayed under a
  new identity after a rotation. (`${ENV_VAR}` in headers already worked; the
  limits doc wrongly said otherwise.)

### Changed

- CI actions moved to their Node 24 majors (checkout v7, setup-java v6,
  upload-artifact v7, download-artifact v8); setup-uv, which no longer
  publishes moving major tags, is pinned to the v10.3.3 commit.

## [0.5.1] - 2026-11-17

Patch release: one data-correctness fix. All 12 packages move to `0.5.1`
together; internal pins stay `>=0.5,<0.6`, so `0.5.0` installs pick it up on
upgrade. No state migration, no behaviour change other than the fix below.

### Fixed

- **`arsenal run` never reprocessed new data for `distributed:` stages with
  `input_version: auto`.** The run id was derived from the literal string
  `auto`, so every later run found the first (already succeeded) Ballista run
  and only reconciled it — silently leaving the output stale. Arsenal now
  resolves `auto` to the input's listing fingerprint first, keys the run by it
  and passes that fingerprint to `ballista run`: unchanged input reconciles the
  same run, changed input submits a new one. `arsenal status` resolves the same
  way and reports `input-unresolved` when the input cannot be listed.

## [0.5.0] - 2026-11-17

Catalog release: a 12th package, **Aquila**, records what data exists, where it
came from and whether it still matches its contract — without any other tool
depending on it. All 12 distributions ship in lockstep with internal pins moved
to `>=0.5,<0.6`. No state migration. Upgrade notes:
[docs/upgrade-0.5.md](docs/upgrade-0.5.md).

### ⚠️ Upgrade notes

- **Pins move to `>=0.5,<0.6`.** Install the whole set together.
- **StateStore is unchanged (schema v3).** 0.5 neither migrates nor backs up any
  state DB; rolling back to 0.4 is a reinstall.
- **`arsenal status` can now exit 1 on contract findings** — only when
  `de-arsenal[catalog]` is installed and `.arsenal/aquila.db` exists.

### Added

- **`de-aquila` (12th package, preview).** A file-backed catalog: `aquila scan`
  reads Pugio/Gladius/Ballista/Hasta specs, the tools' state databases
  (read-only — never migrated, locked or backed up) and local Parquet footers
  into `.arsenal/aquila.db`. Datasets are keyed by normalized location, so
  `out/`, `out/*.parquet` and `./out` are one dataset whichever tool names it.
  Schema versions with diffs (`history`), cross-tool dataset lineage with cycle
  detection and Mermaid output (`lineage`), contract hash tracking and checks
  against the latest schema (`show`), tags, descriptions, deprecation warnings
  for every reader and FTS5 search. Rescans are idempotent. Nothing depends on
  it (tested in both directions).
- `augur index --aquila PATH` (and automatically `.arsenal/aquila.db` when no
  sources file is given) reads table locations from Aquila through read-only
  sqlite, so `de-augur` gains no dependency. The 34-case eval gives identical
  per-case outcomes with either source.
- `arsenal status` gains a `catalog` block — totals, contract findings,
  deprecation warnings — with the `de-arsenal[catalog]` extra.

## [0.4.0] - 2026-11-17

P2 release: two new execution tools (Hasta streaming/CDC, Ballista
distributed transforms) on a shared, engine-neutral execution contract, plus
the experimental Augur package. 11 distributions now ship in lockstep with
internal pins moved to `>=0.4,<0.5`. Upgrade notes:
[docs/upgrade-0.4.md](docs/upgrade-0.4.md).

### ⚠️ Upgrade notes

- **StateStore schema v3 (forward-only).** The first `0.4` process that opens a
  `0.3` state DB migrates it (v1 → v3: additive tables plus one ledger index)
  and first writes a backup next to it (`backups/<name>-v<old>-<stamp>.sqlite`).
  A DB written by a newer version is refused, never downgraded. Rollback to
  `0.3` = stop all runners and restore that backup.
- **Pins move to `>=0.4,<0.5`.** Install the whole set together; `0.3.x`
  installs will not pick this up automatically.
- **`onager compact` may now refuse.** A dataset that a Hasta stream writes to is
  compacted only while no runner holds its lease and no batch is
  written-but-uncommitted (`DatasetBusyError`). Batch-only datasets are
  unaffected.

### Added

- **`de-hasta` (10th package).** Leased polling microbatch streaming from cursor
  REST APIs and Postgres outbox CDC (`I`/`U`/`D` envelopes ordered by
  `sequence`, applied transactionally to DuckDB/Postgres with an event-id
  ledger). Each batch is written before its fenced checkpoint advances, so a
  crash replays at most the uncommitted batch under the same identity —
  100,000 events through 12 crashing runners arrive exactly once
  (`tests/test_resume_100k.py`). Operations: `hasta checkpoint show|reset`
  (`hasta status` alias, health block, `--max-lag-seconds`), graceful
  `SIGINT`/`SIGTERM` stop, a runnable quickstart under `examples/hasta`.
  Throughput ceiling ~334k events/s in-process on an M3 Pro, network
  excluded ([benchmarks/RESULTS.md](benchmarks/RESULTS.md)).
- **`de-ballista` (11th package).** Spark-on-Kubernetes execution of a portable
  Gladius plan with Iceberg as the only accepted production output: one tagged
  snapshot per logical run, retries reuse it, input versions pinned by Iceberg
  snapshot id or Parquet listing fingerprint. `ballista plan --probe` checks the
  live environment (spark-submit, API `/readyz`, driver RBAC, staging
  create-only writes, Iceberg catalog, digest-pinned image). The base install
  has no Spark/Kubernetes/Iceberg dependency (`spark-kubernetes`, `iceberg`,
  `object-store` extras). Verified in CI by a DuckDB↔Spark golden corpus and a
  kind + MinIO + Iceberg REST end-to-end run.
- **Engine-neutral execution contract (`arsenal-core`).** Execution
  models/capabilities, canonical hashing, output proofs, fenced leases, run
  records and a stream checkpoint/batch ledger in StateStore;
  `arsenal_core.writers` lets maintenance tools take every registered stream
  writer's lease (`exclusive_dataset`).
- **Gladius portable `LogicalPlan` v1** with DuckDB and Spark renderers.
  `compile_sql()` stays as a compatibility wrapper; raw `sql` and Python UDF
  steps remain local-only and are rejected by portable preflight. `concat()` is
  not portable (NULL semantics differ) — use `||`.
- **Pugio sink capability contracts** and CDC apply sinks used by Hasta.
- **Scorpio stream health and run summaries.** `assess_stream`
  (healthy/lagging/stalled/failing/unknown with reasons) and `summarize_runs`.
- **Spatha built-in actions.** `command` tasks (argv, no shell, output kept out
  of errors) and `ballista_reconcile`, so dependents start only after a
  distributed run succeeds.
- **`arsenal.yaml` `streams:` and `distributed:` stages** behind the
  `de-arsenal[streaming]` / `de-arsenal[distributed]` extras, run in order
  collect → stream → transform → distributed; re-running reconciles the same
  Ballista run. `arsenal status` prints stream health and run state as JSON and
  exits 1 when something needs attention. A missing extra fails before
  anything runs, with the install command.
- **`de-augur` (9th package, experimental).** A natural-language entry point on
  top of the Parquet lake: schema retrieval (lexical, over table/column names and
  sample values — no vector DB) → LLM (Anthropic or OpenAI over plain `httpx`, no
  SDK) → SELECT-only guard → DuckDB. Every call is traced to JSONL. `augur eval`
  runs a YAML case file against golden SQL and classifies each case into one of
  nine outcomes (`RETRIEVAL_MISS`, `NON_SELECT`, `UNANSWERABLE`,
  `HALLUCINATED_TABLE`, `HALLUCINATED_COLUMN`, `EXEC_ERROR`, `WRONG_SHAPE`,
  `WRONG_RESULT`, `CORRECT`), writing results as Parquet so `gladius query` can
  aggregate them. Ships 34 cases over a seed-fixed synthetic fixture, the
  two-week analysis protocol ([docs/10-augur-eval-protocol.md](docs/10-augur-eval-protocol.md))
  and an article template. Live API calls are not yet exercised in CI.

### Fixed

- Hasta source errors no longer leak credentials: HTTP failures become
  classified `FatalError`/`RetryableError` lines with the URL's password and
  query values masked (previously a raw `httpx` traceback with the full URL),
  and Postgres outbox errors mask the DSN.

## [0.3.0] - 2026-08-14

Correctness and hardening pass. Every item below was found by adversarially
exercising the shipped code (not by review) and is pinned by a regression test
that fails the way the original defect failed.

### ⚠️ Breaking

`offset`/`page` REST pipelines change their unit ids (see the `unit_key` entry
below). An existing state DB will treat every unit as new and re-collect the
whole source, and a parquet sink will keep the files written under the old ids
alongside the new ones — i.e. duplicated rows in the dataset.

**Migration:** before the first run on `0.3.0`, clear the pipeline's
`state_dir` and its sink output directory, then re-run. `cursor`/`link`
pipelines and non-REST sources are unaffected. Cross-package pins move to
`>=0.3,<0.4` so `0.2.x` installs will not pick this up automatically.

### Fixed

- **Statement injection through `filter`/`derive`/`map` expressions.** These
  expressions are interpolated into the `COPY (<compiled SQL>) TO ...` template
  that `gladius run` executes, with no validation, so a `;` let a spec close the
  wrapper and run a second statement — reproduced end to end, writing an
  attacker-chosen file while the run reported success. The `sql` step already
  rejected `;`; the same rule now applies to every expression slot, and each
  interpolation site is parenthesised so a stray `)` is a parse error instead of
  a scope escape. Expression *contents* are still unvalidated by design (the dbt
  trust model) — the residual boundary is now written down in
  [docs/08-limits.md](docs/08-limits.md).
- **`offset`/`page` unit keys ignored the page size.** `unit_key` was
  `offset={n}`, so changing `pagination.size` produced the same `unit_id` for a
  different row range: the rerun skipped it as already done and state silently
  diverged from the data. `docs/02-architecture.md` had specified
  `offset=200:limit=100` from the start — the implementation had drifted.
  **Breaking for `offset`/`page` pipelines:** unit ids change, so an existing
  state DB re-collects everything and a parquet sink keeps the old-id files
  alongside the new ones. Clear `state_dir` and the output directory before
  rerunning.
- **Concurrent parquet writes could publish a corrupt file.** The temp path was
  the deterministic `{unit_id}.parquet.tmp`, so two writers of the same unit
  interleaved into one file before each called `os.replace` — the rename is
  atomic but the bytes it published were not. Temp names now carry pid and a
  random suffix, and a failed write no longer leaves an orphan `.tmp`.
  The regression test then surfaced a second, Windows-only half of the same
  problem: Windows refuses to rename onto a destination another handle holds
  open, so concurrent writers of one unit hit `PermissionError` where POSIX
  succeeds. The replace is now retried briefly and, if contention persists,
  raised as `RetryableError` so the runner absorbs it as the transient failure
  it is.
- **`unique` reported nulls as duplicates.** `pc.count_distinct` defaults to
  `mode="only_valid"`, so subtracting it from `len(col)` counted every null as a
  duplicate: a column of `[1, 2, None, None]` reported two violations. Under the
  default `quarantine` policy that silently sent clean batches to the DLQ. Nulls
  are now excluded from both sides, matching the null discipline `min`/`max`
  already documented.
- **YAML syntax errors escaped as raw tracebacks.** `load_pipeline` and
  `load_transform` called `yaml.safe_load` outside their `try`, so a syntax
  mistake — an unquoted `timestamp[s]` inside a flow mapping, say — surfaced as
  a multi-line pyyaml dump with a caret instead of a `FatalError`, even though
  the same functions already translated `OSError` and pydantic
  `ValidationError`. All three loaders (pipeline, transform, and the
  `arsenal.yaml` manifest) now emit one line: `invalid YAML in {path}:
  {context}: {problem} (line N, column M)`. The manifest loader was catching
  `yaml.YAMLError` already but formatting it with `str(e)`, which is the same
  multi-line dump. A decode failure on a non-UTF-8 spec is translated too. The
  shared formatter lives in the new `arsenal_core.yaml_io`.
- **Release workflow published sdist-only for a single package.** The selection
  glob `{name}-{version}.*` matches `.tar.gz` but not
  `-py3-none-any.whl`, and the existence guard passed on the sdist, so the
  manual bootstrap path shipped without a wheel and said nothing. Both artifact
  shapes are now selected and independently asserted. The tag-push path uploads
  all of `dist/` and was unaffected.

## [0.2.2] - 2026-08-13

Packaging fixes found while verifying `0.2.1` from a clean environment.

### Fixed

- `pugio` did not declare its runtime dependency on `de-scutum`. The uv
  workspace resolved it locally, so tests and CI were green while the published
  wheel was broken.
- `onager` and `scutum` were renamed to the `de-onager` / `de-scutum`
  distributions after the bare names turned out to be taken on PyPI. Import
  packages and CLIs are unchanged.

## [0.2.1] - 2026-08-13

### Fixed

- `scorpio` was renamed to `de-scorpio`. The bare name belongs to an unrelated
  PyPI project, so `pugio` 0.2.0 shipped declaring a dependency on a stranger's
  package. Distribution names are now verified against PyPI before release (see
  `docs/reference/packaging.md`).

## [0.2.0] - 2026-08-13

P1 platform release. The workspace packages now share the `0.2.0` version.
The transform package is published as `de-gladius`; its Python import package
and `gladius` CLI remain unchanged.

### Added

- Schema snapshot comparison and drift reporting in `arsenal-core`.
- Incremental transforms and Python UDF steps in Gladius.
- Object-storage and dlt source capabilities in Pugio.
- Onager compaction/backfill, Scorpio freshness checks, Scutum data contracts
  and locks, and Spatha workflow planning.
- Tag-driven release verification, distribution builds, and PyPI publishing.

### Changed

- The PyPI distribution name `gladius` is replaced by `de-gladius`; existing
  `import gladius`, `gladius` CLI, and source directory names remain stable.
- Published inter-package dependency ranges now target `>=0.2,<0.3`.

## [0.1.1] - 2026-07-27

Patch release: `windows-latest` CI is green for the first time (282 passed,
21 skipped — identical to Linux/macOS). Both fixes are CI/packaging-level;
no pipeline behaviour changes.

### Fixed

- Windows CI: `scripts/gen_schema_docs.py --check` failed on `windows-latest`
  (`schemas/pipeline.json`, `docs/reference/pipeline-schema.md` reported
  stale) while ubuntu/macOS passed. `PipelineSpec.state_dir` was declared
  `Path = Path(".arsenal")`, and on Windows pydantic cannot serialize the
  `WindowsPath` default (`PydanticJsonSchemaWarning: Default value .arsenal is
  not JSON serializable`), so it drops the `default` key from the generated
  schema — producing artifacts that differ from the committed (POSIX-generated)
  ones. `state_dir` is now `str = ".arsenal"` with a `Path` → `str` coercion
  validator, the same convention `ParquetSinkSpec.path` already used. YAML
  users are unaffected (YAML always yields a string), and Python callers
  passing a `Path` still work via the coercion. A regression test asserts no
  spec field default is a `pathlib` path, so this cannot come back without
  Windows in the loop.
- Windows CI: with the schema gate unblocked, `pytest` ran on `windows-latest`
  for the first time and the 18 testcontainers (Postgres/MySQL) tests ERRORed
  instead of skipping. The `docker_available()` guard added in `e4cefab` only
  checked daemon reachability, and the Windows runner *does* have a live
  daemon — in Windows-container mode, where starting a Linux image (and
  testcontainers' ryuk, with its `/var/run/docker.sock` bind mount) fails with
  `invalid volume specification`. The guard now also requires the daemon to
  report `OSType == "linux"`.

## [0.1.0] - 2026-07-19

First release. Covers milestones M1 (reliability core + collection) through
M4 (umbrella CLI + one-click recipes + release hardening).

### Added

#### Pugio (collection)

- **Sources**
  - REST source with 4 pagination modes: `offset`, `page`, `cursor` (dot-path
    extraction from a response envelope), and `link` (RFC 5988 `Link` header,
    GitHub/Shopify/GitLab style). Cursor and link modes persist the last
    completed cursor to the state store and resume from the frontier on
    restart, rather than replaying from the start.
  - File source: local CSV/JSONL/Excel to Arrow via glob pattern, one file =
    one unit (idempotent by construction). Excel support is an optional
    extra (`pugio[excel]`, via `fastexcel`).
  - Database source: SQLite via the standard-library `sqlite3` driver, and
    PostgreSQL/MySQL via a DuckDB `ATTACH` scanner — no hand-written driver
    or type-mapping code. Units are monotonic key-range chunks, so re-running
    against a grown table only adds new ranges (incremental sync falls out
    of the design; updates to existing rows are out of scope for P0).
  - Python custom-source escape hatch (`type: python`, `target: "pkg.module:ClassName"`)
    for APIs that don't fit the YAML shape. This is also the foundation the
    planned P1 `dlt` wrapper will build on.
- **Auth**: static token and OAuth2 client-credentials, with expiry-buffer
  preemptive refresh and 401-triggered refresh-then-retry-same-unit on
  expiry.
- **Rate limiting**: token-bucket limiter (`rate_limit.rps`) with adaptive
  slowdown on HTTP 429 (`Retry-After` respected).
- **Encoding**: non-UTF-8 REST/file responses (e.g. `euc-kr`) via an explicit
  `encoding` field.
- **Validation gate**: vectorized (`pyarrow.compute`, no row loops) rule
  checks — `not_null`, `unique`, `min`, `max` — with a per-pipeline policy
  of `block` / `quarantine` / `warn`.
- **Dead-letter queue**: quarantined units are isolated to
  `.arsenal/dlq/{pipeline}/{unit_id}.parquet` + a sibling `.json` with
  violation detail; `pugio dlq list` / `pugio dlq retry` inspect and requeue.
- **Sinks**: Parquet (deterministic per-unit filename + atomic `os.replace`),
  DuckDB (transactional delete+insert upsert on `merge_key`), and Postgres
  (`INSERT ... ON CONFLICT ... DO UPDATE`) — all covered by a shared
  idempotency/atomicity contract test suite.
- **Reliability core** (`arsenal-core`): deterministic unit IDs, a SQLite
  (WAL) state store tracking `pending/running/done/failed/quarantined` plus
  per-unit metrics, an error taxonomy (`RetryableError` / `AuthExpiredError`
  / `FatalError`), and a backoff retry wrapper that retries only retryable
  errors. This is what makes `kill -9` mid-run followed by re-run resume
  without duplication or gaps.
- Schema snapshot recording on each run (drift *detection and policy* are
  explicitly P1 — only the snapshot is recorded today).
- CLI: `pugio run <yaml>`, `pugio status <yaml>`, `pugio dlq list|retry`.

#### Gladius (transform)

- Declarative transform YAML: `map` (field-mapping table) plus `steps`
  (`filter` / `rename` / `cast` / `select` / `dedup` / `derive`), each step
  compiling to one CTE in a transparent, inspectable SQL chain.
- DuckDB execution engine, Parquet-in/Parquet-out via Arrow.
- CLI: `gladius compile <yaml>` (prints the generated SQL — no hidden
  behavior), `gladius run <yaml>`, and `gladius query "SELECT ..."` for
  instant ad-hoc SQL over collected Parquet (the "mini warehouse" moment).
- 1 GB / 13M-row single-node transform benchmark recorded in
  `benchmarks/RESULTS.md` (see [docs/08-limits.md](docs/08-limits.md) for how
  to read those numbers).

#### Arsenal (umbrella CLI)

- New package `packages/arsenal` (distribution `de-arsenal`, command
  `arsenal`) — a thin delegation layer over pugio/gladius, no new pipeline
  logic. `arsenal init <recipe>`, `arsenal run` (executes an `arsenal.yaml`
  manifest's pipelines then transforms, in-process, not via subprocess),
  `arsenal query`, plus `arsenal collect ...` / `arsenal transform ...`
  mounted sub-apps that delegate directly to the pugio/gladius CLIs.
- Three one-click recipes, each E2E-tested: `github-issues` (REST → parquet
  → cleaning transform), `csv-cleanup` (file-glob → parquet → dedup+cast
  transform), `api-to-postgres` (REST → validation gate → Postgres upsert
  sink).
- `examples/quickstart/`: an offline, no-account, no-Docker collect →
  transform → query walkthrough verified end-to-end by test.

#### Tooling / docs

- Generated YAML reference: `docs/reference/pipeline-schema.md` and
  `docs/reference/transform-schema.md` render directly from
  `PipelineSpec.model_json_schema()` / `TransformSpec.model_json_schema()`
  (`scripts/gen_schema_docs.py`), plus JSON Schema files for editor
  autocompletion. CI checks generated-doc freshness
  (`scripts/gen_schema_docs.py --check`).
- `docs/08-limits.md`: honest single-node processing envelope (with
  benchmark figures), an explicit "not supported" table, and a per-sink
  idempotency-guarantee table.
- Packaging: `uv build --all-packages` produces 4 wheels (`arsenal-core`,
  `pugio`, `gladius`, `de-arsenal`) with Apache-2.0 license metadata,
  Python 3.11/3.12 classifiers, and project URLs. Clean-venv wheel-install
  smoke test confirms `arsenal --help` / `pugio --help` / `gladius --help`
  all work with no editable/workspace leakage. CI matrix now includes
  `windows-latest`.

### Supported spec fields

Full field-by-field reference (types, defaults, descriptions) is generated
from the Pydantic models and kept current in:

- [`docs/reference/pipeline-schema.md`](docs/reference/pipeline-schema.md) —
  pipeline YAML (`PipelineSpec`): `name`, `state_dir`, `source`
  (discriminated union: `rest` | `file` | `database` | `python`), `sink`
  (discriminated union: `parquet` | `duckdb` | `postgres`), `validate`
  (aliased to `validation`).
- [`docs/reference/transform-schema.md`](docs/reference/transform-schema.md) —
  transform YAML (`TransformSpec`): `name`, `input`, `map`, `steps`
  (`filter` | `rename` | `cast` | `select` | `dedup` | `derive`), `output`.

Compact summary of the source/sink/auth building blocks:

| Block | Key fields |
|---|---|
| `source: rest` | `url`, `headers`, `pagination` (`mode: offset\|page\|cursor\|link`, `param`, `size_param`, `size`, `start_page`, `cursor_param`, `cursor_path`, `record_path`), `rate_limit.rps`, `encoding`, `auth`, `method` (`GET`/`POST`), `body` |
| `source: file` | `path` (glob), `format` (`auto`/`csv`/`jsonl`/`excel`), `encoding` |
| `source: database` | `dialect` (`postgres`/`mysql`/`sqlite`), `dsn_env`, `table`, `split` (`key`, `chunk`) |
| `source: python` | `target` (`"pkg.module:ClassName"`), `options` |
| `auth` | `type` (`static_token`/`oauth2_client_credentials`), `token_env`, `token_url`, `client_id_env`, `client_secret_env`, `expiry_buffer_s` |
| `validate` | `rules[]` (`field`, `not_null`, `unique`, `min`, `max`), `on_violation` (`block`/`quarantine`/`warn`) |
| `sink: parquet` | `path` |
| `sink: duckdb` | `path`, `table`, `merge_key[]` |
| `sink: postgres` | `dsn_env`, `table`, `merge_key[]` |

### Known limitations

Full detail: [docs/08-limits.md](docs/08-limits.md).

- **Postgres sink requires the optional `postgres` extra (`psycopg`).**
  Neither `de-arsenal` nor `pugio`'s base install pulls in `psycopg` —
  install with `uv tool install "de-arsenal[postgres]"` (or
  `pip install "pugio[postgres]"`) before running the `api-to-postgres`
  recipe. Without the extra, `build_sink` on a `sink: postgres` spec raises a
  clean `FatalError` ("postgres sink requires the 'postgres' extra: pip
  install pugio[postgres]") instead of a raw `ModuleNotFoundError`.
- **P0 scope boundary (by design, not a bug)**: no real-time streaming, no
  distributed execution, no schema-drift detection/policy (snapshot is
  recorded, comparison/alerting is not), no incremental transform
  (`incremental: by_unit/by_key`), no `dlt`/`dbt` interop, no S3/GCS sink.
  All of the above are scoped to P1/P2 in [docs/01-scope.md](docs/01-scope.md)
  and reaffirmed in
  [docs/plans/2026-07-12-draft-handoff.md](docs/plans/2026-07-12-draft-handoff.md)
  (ADR #6 build-vs-borrow, ADR #7 escape-hatch-from-P0).
- **`pugio dlq retry` does not support `cursor`/`link` pagination.** Cursor
  frontiers only move forward, so a quarantined past page's `unit_key`
  cannot be reproduced by a future run; `dlq retry` explicitly refuses this
  combination and preserves the DLQ file as evidence rather than silently
  orphaning it. `offset`/`page`/`file`/`database`/`python` sources retry
  normally.
- **DuckDB-scanner database source (postgres/mysql via `ATTACH`) can
  misclassify a bad-credential failure as retryable.** `duckdb.IOException`
  / `ConnectionException` / `TransactionException` are all currently
  classified as `RetryableError`, and DuckDB may surface a permanent auth
  failure as one of these — unlike the direct Postgres sink, which already
  separates sqlstate `28xxx` (auth) into `FatalError`. Net effect: wasted
  retries until backoff is exhausted, not incorrect data.
- **PyPI naming**: the `gladius` distribution name is owned by an unrelated
  project. v0.2.0 resolves this with the `de-gladius` distribution name while
  preserving the `gladius` import path and CLI.
