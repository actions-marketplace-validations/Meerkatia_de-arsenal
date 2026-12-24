# Sources registered with fons

[fons](https://github.com/Meerkatia/fons) is a small single-binary CLI that registers data
sources once (`fons add shop postgres://...`) and queries them with SQL. It keeps them in
`sources.yaml`. de-arsenal reads the same file, so a source added with fons can be named
instead of repeating a connection string in every spec and option.

```bash
fons add shop 'postgres://app:${SHOP_PG_PASSWORD}@db.internal:5432/shop'
fons test shop
```

## Where de-arsenal accepts a fons source

| Where | Before | With fons |
|---|---|---|
| pugio `source` of `type: database` | `dialect: postgres` and `dsn_env: SHOP_DSN` | `from: shop` |
| `libra diff` | `--engine duckdb --database w.duckdb` | `--source wh` |
| `arsenal dataset preview/apply` | `--postgres-dsn-env SHOP_DSN` | `--postgres-source shop` |
| pugio `sink` of `type: redshift` | `dsn_env: RS_DSN` | `from: wh` |
| `pugio transfer` Redshift source and target | `dsn_env: RS_DSN` | `from: wh` |

```yaml
# collect.yaml
source:
  type: database
  from: shop            # the fons source; its kind gives the dialect
  table: orders
  split: {key: id, chunk: 100000}
```

```bash
libra diff --before old.sql --after new.sql --source shop --key order_id
arsenal dataset apply --files 'input/*.csv' --key id \
  --postgres-table ledger.orders --postgres-source shop
```

## Which kinds work where

| fons kind | pugio `from` | `libra --source` | `dataset --postgres-source` |
|---|---|---|---|
| postgres | yes | yes, through DuckDB's postgres extension (not yet verified on a live server) | yes |
| mysql | yes | yes, through DuckDB's mysql extension (not yet verified) | no |
| sqlite | yes | yes, through DuckDB's sqlite extension (not yet verified) | no |
| duckdb | no | yes, opened read-only | no |
| redshift | sink and transfer `from` | yes, **inside Redshift** (psycopg, `BEGIN READ ONLY` session; not yet run on a live cluster) | no |
| trino | no | yes, **inside Trino**; Hive, Iceberg and Delta through its catalogs (verified on trinodb/trino) | no |
| presto | no | yes, **inside Presto**; Hive through its catalogs (verified on prestodb/presto) | no |
| snowflake | no | yes, **inside Snowflake, through the fons binary** (verified on a live account) | no |
| spark | no | yes, **inside Spark / Databricks, through the fons binary** (verified on Databricks serverless) | no |
| files | no (use `type: file`) | no | no |

With `libra --source` on redshift, trino or presto, the comparison SQL runs in that engine,
like `--engine snowflake`: only aggregates come back. Write the engine's own SQL with
`schema.table` names (Trino and Presto default to the catalog and schema in the URL, for
example `trino://me:${TRINO_PASSWORD}@trino.internal/hive/default`). Drivers are extras:
`pip install 'de-libra[redshift]'`, `'de-libra[trino]'` or `'de-libra[presto]'`. The Trino
and Presto Python clients cannot open a read-only transaction, so use a read-only account;
libra itself only runs the SELECTs it builds around one checked query.

```bash
fons add hive 'trino://me:${TRINO_PASSWORD}@trino.internal/hive/default'
libra diff --before old.sql --after new.sql --source hive --key order_id
```

With `libra --source` on snowflake or spark, libra installs no driver: each query is one
`fons pull --on <source>`, which runs it inside Snowflake or Spark (Databricks, serverless
included) and returns only the aggregates libra asks for, as typed Parquet. Connection,
credentials, the read-only check and the source's policy all stay with fons, so fons must be
on PATH (`brew install Meerkatia/fons/fons`). Write that engine's SQL: Snowflake names with the
URL's database and schema as defaults, Databricks `catalog.schema.table`.

```bash
fons add sf 'snowflake://${SNOWFLAKE_USER}:${SNOWFLAKE_PASSWORD}@${SNOWFLAKE_ACCOUNT}/SNOWFLAKE_SAMPLE_DATA/TPCH_SF1?warehouse=${SNOWFLAKE_WAREHOUSE}'
libra diff --before old.sql --after new.sql --source sf --key o_orderkey
```

With `libra --source` on postgres, mysql or sqlite, both queries run in DuckDB with the
database attached read-only as the default catalog, so write `schema.table` in the SQL.
DuckDB pulls the rows it needs; this is not "inside the warehouse" in the sense of
`--engine snowflake`. The report marks such runs as not yet verified.

## Rules

- The file is `$FONS_HOME/sources.yaml`, else `$XDG_CONFIG_HOME/fons/sources.yaml`, else
  `~/.config/fons/sources.yaml`, plus `.fons/sources.yaml` in the working directory, whose
  names win. Format: fons `docs/sources-yaml.md`, version 1. Another version is refused.
  A kind this de-arsenal does not know (added by a newer fons) is kept, and refused only
  when that source is used.
- Secrets stay in the environment. `${VAR}` in a fons URL is read when the source is used,
  not when a spec is checked, so `arsenal check` and `dataset preview` need no credentials.
  An unset variable stops the run and names the variable.
- Connection errors from `libra --source` never print the connection string.
- A source with a fons `policy` that limits tables or masks columns (`allow`, `deny`, `mask`)
  is refused: de-arsenal connects to the database itself and moves whole tables, so it
  cannot keep those rules. Snowflake, Spark and Iceberg sources are the exception: libra reads them
  through the fons binary, which applies the policy (a denied table or a masked column in the
  query is refused by fons). Read such a source through fons (`fons pull`, `fons sql`), or
  register a separate source for pipelines with its own database account. `max_rows` and
  `max_scan_rows` alone do not refuse. A project file cannot drop the global file's policy.
- The fons audit record (`fons log`) holds only what runs through the fons binary.
  `libra --source` on a snowflake, spark or iceberg source runs each query as `fons pull`, so it is
  recorded. On every other kind libra connects with its own driver, and pugio, `pugio
  transfer` and `dataset --postgres-source` always do, so fons never sees those queries. Keep
  the warehouse's own query history (for example Redshift's `STL_QUERY`) if you need a
  record of them.
- de-arsenal reads `sources.yaml`; it never writes it. fons is required at run time only for
  `libra --source` on a snowflake, spark or iceberg source.
