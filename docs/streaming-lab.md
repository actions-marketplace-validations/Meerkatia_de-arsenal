# Streaming lab: Seoul public feeds to Iceberg, Spark, fons and Databricks

[한국어](streaming-lab.ko.md)

One command starts a small streaming platform on one machine and checks it end to end:

```text
Seoul feeds ───► Redpanda ──► Hasta ──► Iceberg catalog `lab` ──────────► Spark SQL models
 bike, commerce,   one topic    offsets in its   local REST catalog on MinIO,   bike_station_5m, bike_shortage,
 parking           a feed       checkpoint, one  or R2 Data Catalog             commerce_area_10m, commerce_type_10m,
 (or --mock)                    snapshot a batch       │        │               parking_free_5m
                                                        │        └─ export.py: a day to Parquet ─► Databricks volume
                                                        │                                          COPY INTO Delta, same models
                                                        └──── fons (DuckDB) ◄── Spark ──── Libra on Spark, DuckDB, Databricks
```

- **Feeds** ([feed.py](../examples/streaming-lab/feed.py)), all public data from the Seoul
  Open Data Plaza with one key (`SEOUL_API_KEY`), or `--mock` with no network:
  - `bike`: 따릉이 station status (`bikeList`), one message per station per poll.
  - `commerce`: 실시간 상권현황 (OA-22385): card payments (Shinhan Card) by business type in
    the busiest areas, refreshed every 10 minutes. The table to line up with card-benefit
    categories (café, convenience store, cinema ...).
  - `parking`: 시영주차장 실시간 주차대수 (OA-21709): free spaces per public car park.
  - `culture` and `prices`, polled once a day: 문화행사 정보 (concerts, exhibitions; for
    culture benefits) and 생필품 농수축산물 가격 (to put a won value on a discount). Models
    `culture_events_current` and `market_prices_latest` keep the latest snapshot.
    The price service orders records by survey day only, so its pages overlap: of 5,000 live
    records about 3,400 to 3,800 were different ones. The model drops the repeats; records
    the pages skipped stay missing until a later poll.
  These four keep the API record whole in a JSON `payload` column; the models
  pick fields out of it, so a field the provider renames changes a model, never a raw table.
- **Hasta** ([streams/](../examples/streaming-lab/streams/)): one Kafka-to-Iceberg stream a
  feed. Offsets live in Hasta's checkpoint; each batch is one Iceberg snapshot tagged with
  the batch id, so a runner killed after the commit does not append the batch twice.
- **Catalog**: `LAB_CATALOG=local` (default) runs Apache's REST catalog fixture on MinIO;
  `LAB_CATALOG=r2` uses Cloudflare R2 Data Catalog (shown as "Basin Catalog" in the
  dashboard). Hasta, Spark and fons all call the catalog `lab`, so one SQL file runs in
  Spark and in DuckDB unchanged.
- **Spark** ([sql/](../examples/streaming-lab/sql/)): Spark 4 with the Iceberg runtime.
  `./lab.sh transform` runs the models through `libra publish`
  ([models.yaml](../examples/streaming-lab/models.yaml)): each is built beside its table and
  checked, and a table changes only when its result passes.
- **fons**: source `lab` is the Iceberg catalog, source `spark` is Spark Connect.
- **Check** ([check.py](../examples/streaming-lab/check.py)): every topic message is in its
  raw table exactly once; Spark's bike tables equal DuckDB running the same SELECT through
  fons; the commerce and parking models, read back by DuckDB, count every raw row once; and
  the incremental tables equal a full build.
- **Databricks** ([databricks/](../examples/streaming-lab/databricks/)): Free Edition compute
  cannot reach the internet, so the server pushes. `export.py` writes a day of each raw table
  to Parquet through fons and uploads it to a Unity Catalog volume (Files API); `run.py`
  COPY INTOs the files into Delta tables and runs the same model files on a SQL warehouse.
- **Libra**: `./lab.sh libra` changes the shortage threshold and reports what the change does
  on Spark, in fons, and on Databricks when its variables are set.

## Run it

You need Docker with Compose, [uv](https://docs.astral.sh/uv/), a checkout of this repository,
and fons 0.7.0 or later (the `iceberg` kind) with its `fons-spark` plugin on `PATH` (or `FONS=/path/to/fons`).

```bash
cd examples/streaming-lab
./lab.sh all        # up; each feed mocked: feed (30 polls), stream, transform; then check
./lab.sh libra      # what moving the shortage threshold from 2 to 4 bikes does
./lab.sh sql "select * from lab.seoul.commerce_type_10m order by payments_max desc limit 5"
./lab.sh down       # stop (data kept); ./lab.sh clean deletes the volumes too
```

Result in a 4 vCPU cloud container, 2026-12-24 (images already pulled):

```text
{"bike":     {"topic_messages": 9000, "raw_rows": 9000, "raw_distinct_offsets": 9000},
 "commerce": {"topic_messages": 180,  "raw_rows": 180,  "raw_distinct_offsets": 180,  "model_readings": 180},
 "parking":  {"topic_messages": 3600, "raw_rows": 3600, "raw_distinct_offsets": 3600, "model_readings": 3600},
 "bike_station_5m_rows_spark": 1800, "bike_station_5m_rows_duckdb": 1800, "bike_station_5m_same": true,
 "bike_shortage_rows_spark": 94, "bike_shortage_rows_duckdb": 94, "bike_shortage_same": true, "ok": true}
```

`./lab.sh all` took 3 min 26 s with all five feeds (57 s with the bike feed alone). Idle memory: Spark 570 MB, catalog 215 MB, Redpanda 150 MB, MinIO
75 MB. `./lab.sh transform` runs in the Spark Connect server that is already up. Every image
has an `arm64` build, so the lab runs on an ARM server (Oracle Ampere) as well as on x86.

The first version of `bike_station_5m.sql` used `sum(bikes)` and the check failed: DuckDB sums
BIGINT into HUGEINT, which comes back as DOUBLE, while Spark keeps BIGINT. The file now casts
the sum. Pin result types in SQL meant to run on more than one engine.

## A bad result does not reach the table

Checked on the running lab on 2026-12-25:

- **The provider renames a field.** Six commerce records arrived with `AREA_SH_PAYMENT_CNT`
  under another name. The rebuilt table still held the old values, but `payments_max` was NULL
  in all 6 new rows. `commerce_area_10m` was blocked and kept its 6 good rows;
  `commerce_type_10m`, which does not use the field, was published. With the SQL reading both
  names, the next run published all 12 rows with values.
- **A join doubles the rows.** `bike_station_5m` was blocked on 600 duplicate keys, and
  `bike_shortage`, which reads it, was skipped.

The blocked result stays in `<table>__libra_audit` until the next run. After an intended
change, run `./lab.sh transform commerce --accept columns_removed`, with the metric that
blocked it. `./lab.sh databricks models` still replaces its Delta tables without this check.

## Only the new buckets are rebuilt

Four models group a raw table by 5 or 10 minutes (`bike_station_5m`, `parking_free_5m`,
`commerce_area_10m`, `commerce_type_10m`). [models.yaml](../examples/streaming-lab/models.yaml)
marks them `incremental`, so `./lab.sh transform` rebuilds only the buckets that rows loaded
since the last run fall in, late rows included. The other three keep only the latest state and
are rebuilt in full when their source changed. How it works and when it falls back to a full rebuild:
[Libra](../packages/libra/README.md#rebuild-only-what-changed).

- A model whose source has no new rows is left alone, such as the two daily ones on most runs.
  Models that do not read each other are published two at a time (`jobs` in models.yaml).
- `./lab.sh transform --full` rebuilds everything. The first run after an upgrade does so by
  itself, and gives the four tables a partition a day.
- `./lab.sh transform --verify` compares the incremental tables with a full build and changes
  nothing. `./lab.sh check` includes it. Run it once a day on a real feed.

With the lab's mock data it saves nothing, since a few thousand rows are quick to rebuild. On
19 million bike rows (24 days of 2,740 stations, local catalog) a full rebuild with its checks
took 177 s and an incremental one 10 s. On R2, with about 970,000 real bike rows, it was 45 to 48 s
against 27 to 29 s.

`./lab.sh incremental-check` tries the ways this can go wrong on made-up data: late rows, changed
values, keys that disappear, compaction, rows deleted from the source, a table edited by something
else. It compares each result with a full build. It uses only its own namespace,
`lab.libra_check`, and drops it at the end.

## How far behind a feed is

`./lab.sh lag bike` asks Redpanda and the raw table through fons (0.8.0 or later) and prints the
messages per partition that are not loaded yet. `hasta status streams/bike.yaml` also says how
long the oldest one has waited, and `--fail-on-alert` turns that into an exit code for a timer.

## Real Seoul data

```bash
export SEOUL_API_KEY=...                      # data.seoul.go.kr, 일반 인증키
./lab.sh feed commerce --real --probe         # one call, no Kafka: prints the first record
./lab.sh feed parking --real --probe
./lab.sh feed bike --real                     # runs on; one process per feed
./lab.sh stream bike 1000000                  # or run Hasta under a supervisor
```

Service and field names were checked against live responses on 2026-12-24 (`--probe`), and
the mock feeds follow those shapes; if a service name stops working, `--probe` prints the
API's error code. The portal states 1,000
calls a day for its real-time subway API and no number we could find for these services:
check the limit shown for your key. Until it is known, the default intervals (`--interval`
changes them) keep all three feeds under 1,000 a day together (bike 600 s, commerce 1,800 s for
6 areas, parking 600 s: about 864 calls). Registering the service in the portal's gallery
lifts the limit. With a second key in `SEOUL_API_KEY_2`, commerce and parking use it and
bike gets the first key to itself: bike 300 s, commerce 1,200 s, parking 600 s. The data is public; keep personal data (app events, user locations) out of
this lab's buckets.

## R2 Data Catalog

Create a catalog in the Cloudflare dashboard (Basin Catalog, or R2 Data Catalog: it makes
the bucket), then an R2 API token with Admin Read & Write on that bucket.

```bash
export LAB_CATALOG=r2
export R2_CATALOG_URI=https://catalog.cloudflarestorage.com/<account-id>/<bucket>
export R2_WAREHOUSE=<account-id>_<bucket>
export R2_CATALOG_TOKEN=...        # never in the repo or in sources.yaml
./lab.sh up                        # Redpanda and Spark only; no MinIO or local catalog
```

Hasta reads the token from `PYICEBERG_CATALOG__LAB__TOKEN`, fons from `${R2_CATALOG_TOKEN}` at
query time, and Spark from `.state/spark-defaults.conf` (the directory is mode 700). Data files
are read with credentials the catalog vends, which carry the token's R2 permissions: give
readers a read-only token.

## Databricks Free Edition

```bash
export DATABRICKS_SERVER_HOSTNAME=...  DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/<id>
export DATABRICKS_TOKEN=...            # the variables Libra's databricks engine reads
./lab.sh databricks setup              # schema seoul and volume landing in `workspace`
./lab.sh export --upload               # yesterday (Seoul time); run daily from cron
./lab.sh databricks load               # COPY INTO: each file is loaded once
./lab.sh databricks models             # the lab's sql/*.sql on the SQL warehouse
./lab.sh libra                         # now also on Databricks
```

Export finished days: COPY INTO skips a file it has loaded, even if it was re-sent with more
rows. To replace a day, export it again and run `./lab.sh databricks load --day 2026-12-24`,
which deletes that day's rows and loads its files with COPY INTO's force option.

Run on a Free Edition workspace on 2026-12-24 from the Oracle server, reading the real R2
tables (a partial first day): 32,844 bike, 24 commerce, 610 parking, 10,000 culture and
10,000 price rows exported, uploaded and loaded; all seven models built on the serverless
SQL warehouse; and Libra gave the same report on DuckDB over R2, on Spark and on Databricks
(shortage threshold 2 → 4: 537 → 799 rows, 262 keys only after, no changed values).
Free Edition compute cannot reach the internet and its warehouse stops when idle; a daily
push from the server needs neither.

## Writing the transforms

- One `CREATE OR REPLACE TABLE <catalog>.<namespace>.<table> USING iceberg AS SELECT ...` per
  file, with catalog-qualified names. Libra accepts such a file (it runs only the SELECT), and
  arche reads it: the lab's three tables show in arche's Data flow tab as raw → 5m → shortage.
  arche does not read Hasta's YAML yet, so the raw table shows as "comes from outside the
  repository".
- Use SQL both engines read the same way (`floor`, `CAST`, window functions), and cast
  aggregates to the type you want.

## Not covered

- The local REST catalog is Apache's test fixture with a SQLite file on a volume: fine for a
  lab, not for a shared catalog; use `LAB_CATALOG=r2`, or point the clients at Polaris or
  Lakekeeper.
- Spark runs in local mode in one container. Spark on Kubernetes is the
  [Ballista lab](local-lab.md).
- With the local catalog there is no compaction or snapshot expiry job, and a long-running
  append stream makes many small files. R2 Data Catalog does both when they are turned on;
  expire snapshots only for older batches than a crashed runner could replay.
- The commerce and parking models are Spark SQL (`get_json_object`); they are not compared
  with DuckDB, which spells JSON functions differently.
