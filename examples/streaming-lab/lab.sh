#!/usr/bin/env bash
# Streaming lab: Seoul public feeds -> Redpanda -> Hasta -> Iceberg -> Spark, checked through fons.
#
#   ./lab.sh all                   # up, then every feed mocked: feed, stream, transform; check
#   ./lab.sh up | down | clean     # start / stop / stop and delete every volume and .state
#   ./lab.sh feed FEED [args]      # FEED: bike, commerce, parking, culture, prices. --mock --polls 30;
#                                  #   SEOUL_API_KEY=... ./lab.sh feed bike --real (runs on)
#                                  #   SEOUL_API_KEY=... ./lab.sh feed commerce --probe (one call)
#   ./lab.sh stream FEED [N]       # Hasta: topic -> lab.seoul.<feed>_raw, at most N batches (20)
#   ./lab.sh transform [FEED] [args]   # Spark SQL models of one feed (default: every feed with
#                                  #   data), checked before they replace their tables (libra publish)
#   ./lab.sh check                 # check.py: exactly once per feed, Spark == DuckDB; and the
#                                  #   incremental tables equal a full build
#   ./lab.sh incremental-check     # libra incremental models on made-up data in a scratch namespace
#   ./lab.sh lag [FEED]            # messages per partition not loaded yet, through fons (0.8.0)
#   ./lab.sh libra                 # Libra: changing the shortage threshold, on Spark and in fons
#   ./lab.sh sql "<query>"         # fons sql against the lab (sources lab and spark)
#   ./lab.sh export [DATE] [--upload]  # a day (Seoul time) of raw tables to Parquet / the volume
#   ./lab.sh databricks STEP       # setup | load | models | counts on a Databricks SQL warehouse
#
# Catalog: LAB_CATALOG=local (default) runs an Iceberg REST catalog on MinIO next to Redpanda.
# LAB_CATALOG=r2 uses Cloudflare R2 Data Catalog instead and needs R2_CATALOG_URI,
# R2_WAREHOUSE and R2_CATALOG_TOKEN (an R2 API token with Admin Read & Write on the bucket).
# Nothing secret is written to the repo: the token reaches Spark through .state/ (mode 700).
#
# Needs Docker with compose, uv, and fons with the iceberg kind and the fons-spark plugin on
# PATH (or FONS=/path/to/fons). Everything listens on 127.0.0.1 only.
set -euo pipefail

LAB="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$LAB/../.." && pwd)"
export LAB_STATE_DIR="${LAB_STATE_DIR:-$LAB/.state}"
export LAB_CATALOG="${LAB_CATALOG:-local}"
export KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:19092}"
export LAB_CATALOG_URI="${LAB_CATALOG_URI:-http://localhost:8181}"
export LAB_S3_ENDPOINT="${LAB_S3_ENDPOINT:-http://localhost:9000}"
export LAB_S3_KEY="${LAB_S3_KEY:-lab}"
export LAB_S3_SECRET="${LAB_S3_SECRET:-lab-secret-change-me}"
export FONS_HOME="${FONS_HOME:-$LAB_STATE_DIR/fons}"
export FONS="${FONS:-fons}"
export LAB_SPARK_REMOTE="${LAB_SPARK_REMOTE:-sc://localhost:15002}"
ICEBERG_VERSION="${ICEBERG_VERSION:-1.10.1}"
SPARK_CLIENT_VERSION=4.0.1  # the server's version in compose.yaml
MAVEN_HOSTS=(https://repo1.maven.org/maven2 https://repo.maven.apache.org/maven2)
COMPOSE=(docker compose -f "$LAB/compose.yaml")
FEEDS=(bike commerce parking culture prices)

say() { printf '\n== %s\n' "$*" >&2; }

models() {
  case "$1" in
    bike) echo "bike_station_5m bike_shortage" ;;
    commerce) echo "commerce_area_10m commerce_type_10m" ;;
    parking) echo "parking_free_5m" ;;
    culture) echo "culture_events_current" ;;
    prices) echo "market_prices_latest" ;;
    *) echo "unknown feed: $1 (bike, commerce, parking, culture or prices)" >&2; exit 2 ;;
  esac
}

raw_table() {
  case "$1" in
    culture) echo culture_events_raw ;;
    prices) echo market_prices_raw ;;
    *) echo "$1_status_raw" ;;
  esac
}

# Catalog `lab` for every client: pyiceberg (Hasta) through PYICEBERG_CATALOG__LAB__*, Spark
# through .state/spark-defaults.conf, fons through its source `lab`.
catalog_env() {
  mkdir -p "$LAB_STATE_DIR"
  chmod 700 "$LAB_STATE_DIR"
  case "$LAB_CATALOG" in
    local)
      export PYICEBERG_CATALOG__LAB__URI="$LAB_CATALOG_URI"
      export PYICEBERG_CATALOG__LAB__WAREHOUSE=lab
      export PYICEBERG_CATALOG__LAB__S3__ENDPOINT="$LAB_S3_ENDPOINT"
      export PYICEBERG_CATALOG__LAB__S3__ACCESS_KEY_ID="$LAB_S3_KEY"
      export PYICEBERG_CATALOG__LAB__S3__SECRET_ACCESS_KEY="$LAB_S3_SECRET"
      export PYICEBERG_CATALOG__LAB__S3__PATH_STYLE_ACCESS=true
      export PYICEBERG_CATALOG__LAB__S3__REGION=us-east-1
      ;;
    r2)
      local var
      for var in R2_CATALOG_URI R2_WAREHOUSE R2_CATALOG_TOKEN; do
        [[ -n "${!var:-}" ]] || { echo "LAB_CATALOG=r2 needs $var" >&2; exit 2; }
      done
      R2_BUCKET="${R2_BUCKET:-${R2_CATALOG_URI##*/}}"
      export PYICEBERG_CATALOG__LAB__URI="$R2_CATALOG_URI"
      export PYICEBERG_CATALOG__LAB__WAREHOUSE="$R2_WAREHOUSE"
      export PYICEBERG_CATALOG__LAB__TOKEN="$R2_CATALOG_TOKEN"
      ;;
    *) echo "LAB_CATALOG is local or r2, not $LAB_CATALOG" >&2; exit 2 ;;
  esac
}

spark_conf() {
  local conf="$LAB_STATE_DIR/spark-defaults.conf"
  {
    cat "$LAB/spark/base.conf"
    echo
    echo "# catalog lab: LAB_CATALOG=$LAB_CATALOG (written by lab.sh)"
    if [[ "$LAB_CATALOG" == r2 ]]; then
      echo "spark.sql.catalog.lab.uri $R2_CATALOG_URI"
      echo "spark.sql.catalog.lab.warehouse $R2_WAREHOUSE"
      echo "spark.sql.catalog.lab.token $R2_CATALOG_TOKEN"
      echo "spark.sql.catalog.lab.header.X-Iceberg-Access-Delegation vended-credentials"
      echo "spark.sql.catalog.lab.s3.remote-signing-enabled false"
    else
      echo "spark.sql.catalog.lab.uri http://catalog:8181"
      echo "spark.sql.catalog.lab.warehouse lab"
      echo "spark.sql.catalog.lab.io-impl org.apache.iceberg.aws.s3.S3FileIO"
      echo "spark.sql.catalog.lab.s3.endpoint http://minio:9000"
      echo "spark.sql.catalog.lab.s3.path-style-access true"
      echo "spark.sql.catalog.lab.client.region us-east-1"
    fi
  } >"$conf.part"
  chmod 644 "$conf.part"  # read by the container's spark user; .state itself is 700
  mv "$conf.part" "$conf"
}

jars() {
  mkdir -p "$LAB/jars"
  for artifact in iceberg-spark-runtime-4.0_2.13 iceberg-aws-bundle; do
    local jar="$LAB/jars/$artifact-$ICEBERG_VERSION.jar"
    [[ -s "$jar" ]] && continue
    say "downloading $artifact $ICEBERG_VERSION"
    local path="org/apache/iceberg/$artifact/$ICEBERG_VERSION/$artifact-$ICEBERG_VERSION.jar" ok=""
    # Maven Central's CDN sometimes answers 404 for a file it has; try again, then the mirror.
    for attempt in 1 2 3 4 5 6; do
      local host="${MAVEN_HOSTS[$((attempt % 2))]}"
      if curl -fsSL --retry 3 -o "$jar.part" "$host/$path"; then ok=1; break; fi
      sleep "$attempt"
    done
    [[ -n "$ok" ]] || { echo "could not download $path" >&2; exit 1; }
    mv "$jar.part" "$jar"
  done
}

wait_for() {
  local what=$1; shift
  for _ in $(seq 1 90); do
    "$@" >/dev/null 2>&1 && return 0
    sleep 2
  done
  echo "$what is not ready after 3 minutes; see: docker compose -f $LAB/compose.yaml logs" >&2
  return 1
}

spark_ready() { "${COMPOSE[@]}" logs spark 2>/dev/null | grep -q 'Spark Connect server started'; }

fons_sources() {
  command -v "$FONS" >/dev/null || { echo "fons not found: install it, or set FONS=/path/to/fons" >&2; exit 2; }
  mkdir -p "$FONS_HOME"
  # ${VAR} stays in sources.yaml; fons reads the value from the environment at query time.
  "$FONS" rm lab >/dev/null 2>&1 || true
  "$FONS" rm spark >/dev/null 2>&1 || true
  if [[ "$LAB_CATALOG" == r2 ]]; then
    "$FONS" add lab "iceberg://${R2_CATALOG_URI#https://}?warehouse=$R2_WAREHOUSE&token=\${R2_CATALOG_TOKEN}&data=s3://$R2_BUCKET/" >/dev/null
  else
    "$FONS" add lab "iceberg+http://localhost:8181?warehouse=lab&data=s3://warehouse/&s3_endpoint=localhost:9000&s3_key_id=\${LAB_S3_KEY}&s3_secret=\${LAB_S3_SECRET}&s3_url_style=path&s3_use_ssl=false&s3_region=us-east-1" >/dev/null
  fi
  "$FONS" add spark "spark://localhost:15002" >/dev/null
}

cmd_up() {
  jars
  spark_conf
  if [[ "$LAB_CATALOG" == r2 ]]; then
    say "starting Redpanda and Spark (catalog: R2 Data Catalog $R2_WAREHOUSE)"
    "${COMPOSE[@]}" up -d --wait redpanda
    "${COMPOSE[@]}" up -d --force-recreate spark
  else
    say "starting Redpanda, MinIO, the Iceberg REST catalog and Spark"
    "${COMPOSE[@]}" up -d --wait redpanda minio
    "${COMPOSE[@]}" up -d catalog
    "${COMPOSE[@]}" up -d --force-recreate spark
    wait_for "the Iceberg catalog" curl -sf "$LAB_CATALOG_URI/v1/config"
  fi
  wait_for "Spark Connect" spark_ready
  "${COMPOSE[@]}" ps --format '{{.Service}}\t{{.Status}}' >&2
}

cmd_feed() {
  local feed="${1:-}"; shift || true
  models "$feed" >/dev/null
  local args=("$@")
  if [[ ${#args[@]} -eq 0 ]]; then args=(--mock --polls 30); fi
  if [[ "${args[0]}" == "--real" ]]; then args=("${args[@]:1}"); fi
  say "feed $feed: ${args[*]:-Seoul API, runs on}"
  uv run --project "$REPO" --with confluent-kafka python "$LAB/feed.py" "$feed" "${args[@]}"
}

cmd_stream() {
  local feed="${1:-}" batches="${2:-20}"
  models "$feed" >/dev/null
  say "Hasta: streams/$feed.yaml (at most $batches batches)"
  uv run --project "$REPO" hasta run "$LAB/streams/$feed.yaml" --max-batches "$batches"
}

# The feeds that have a raw table, asked over Spark Connect: LAB_SPARK_REMOTE may point at a
# Spark that this compose project does not run.
feeds_with_raw() {
  local feed pairs=()
  for feed in "${FEEDS[@]}"; do pairs+=("$feed=lab.seoul.$(raw_table "$feed")"); done
  uv run --project "$REPO" --with "pyspark-client==$SPARK_CLIENT_VERSION" python - "${pairs[@]}" <<'PY'
import os
import socket
import sys
from urllib.parse import urlsplit

from pyspark.sql import SparkSession

remote = os.environ["LAB_SPARK_REMOTE"]
try:  # the client itself retries for minutes before it says the server is not there
    at = urlsplit(remote)
    socket.create_connection((at.hostname, at.port or 15002), timeout=10).close()
except OSError as exc:
    sys.exit(f"no Spark Connect server at {at.hostname}:{at.port or 15002} ({exc})")
spark = SparkSession.builder.remote(remote).getOrCreate()
for pair in sys.argv[1:]:
    feed, table = pair.split("=")
    if spark.catalog.tableExists(table):
        print(feed)
PY
}

cmd_transform() {
  local feeds=() feed model wanted=() found
  while [[ $# -gt 0 && "$1" != --* ]]; do feeds+=("$1"); shift; done
  if [[ ${#feeds[@]} -eq 0 ]]; then
    found="$(feeds_with_raw)"  # on its own line, so a Spark that is down stops the script
    for feed in $found; do feeds+=("$feed"); done
  fi
  [[ ${#feeds[@]} -gt 0 ]] || { echo "no raw table yet: run ./lab.sh stream FEED first" >&2; exit 2; }
  for feed in "${feeds[@]}"; do
    for model in $(models "$feed"); do wanted+=(--model "$model"); done
  done
  # Built beside each table, checked, then published (models.yaml). Exit 1: one was blocked.
  say "libra publish: ${feeds[*]}"
  uv run --project "$REPO" --with "pyspark-client==$SPARK_CLIENT_VERSION" \
    libra publish "$LAB/models.yaml" "${wanted[@]}" "$@"
}

cmd_check() {
  fons_sources
  say "check: exactly once per feed, and Spark == DuckDB"
  uv run --project "$REPO" --with confluent-kafka python "$LAB/check.py"
  cmd_transform --verify   # the incremental tables equal a full build
}

cmd_incremental_check() {
  uv run --project "$REPO" --with "pyspark-client==$SPARK_CLIENT_VERSION" \
    python "$LAB/incremental_check.py" "$@"
}

# How far each partition of a raw table is behind its topic. Hasta's offsets are not in a
# consumer group, but it writes them into the table.
cmd_lag() {
  local feed="${1:-bike}" raw
  models "$feed" >/dev/null
  raw="$(raw_table "$feed")"
  fons_sources
  "$FONS" rm bus >/dev/null 2>&1 || true
  "$FONS" add bus "kafka+plaintext://${KAFKA_BOOTSTRAP:-localhost:19092}" >/dev/null
  "$FONS" sql "with loaded as (
      select _kafka_partition as part, max(_kafka_offset) + 1 as next_offset
      from lab.seoul.$raw group by 1)
    select p.\"partition\", p.end_offset, coalesce(l.next_offset, p.start_offset) as next_offset,
      p.end_offset - coalesce(l.next_offset, p.start_offset) as behind
    from bus.main.partitions p left join loaded l on l.part = p.\"partition\"
    where p.topic = 'seoul.${raw%_raw}' order by 1"
}

cmd_libra() {
  fons_sources
  local before="$LAB/sql/bike_shortage.sql" after tmp
  tmp="$(mktemp -d)"
  after="$tmp/bike_shortage.sql"
  sed 's/min_bikes <= 2/min_bikes <= 4/' "$before" >"$after"
  for source in spark lab; do
    say "Libra on $source: shortage threshold 2 -> 4"
    uv run --project "$REPO" libra diff --before "$before" --after "$after" \
      --key station_id --source "$source" || true
  done
  if [[ -n "${DATABRICKS_HTTP_PATH:-}" ]]; then
    # The same two files on the Delta copy that ./lab.sh databricks built.
    local catalog="${DATABRICKS_CATALOG:-workspace}"
    sed "s/lab\.seoul\./$catalog.seoul./g" "$before" >"$tmp/before_dbx.sql"
    sed "s/lab\.seoul\./$catalog.seoul./g" "$after" >"$tmp/after_dbx.sql"
    say "Libra on Databricks ($catalog): shortage threshold 2 -> 4"
    uv run --project "$REPO" libra diff --before "$tmp/before_dbx.sql" --after "$tmp/after_dbx.sql" \
      --key station_id --engine databricks || true
  fi
}

cmd_export() {
  fons_sources
  uv run --project "$REPO" python "$LAB/databricks/export.py" "$@"
}

cmd_databricks() {
  uv run --project "$REPO" python "$LAB/databricks/run.py" "$@"
}

cmd_all() {
  cmd_up
  local feed
  for feed in "${FEEDS[@]}"; do
    if [[ "$feed" == culture || "$feed" == prices ]]; then
      cmd_feed "$feed" --mock --polls 2   # daily snapshots: two days
    else
      cmd_feed "$feed" --mock --polls 30
    fi
    cmd_stream "$feed" 20
    cmd_transform "$feed"
  done
  cmd_check
}

case "${1:-}" in
  up|feed|stream|transform|check|lag|libra|sql|all|export) catalog_env ;;
esac
case "${1:-}" in
  up) cmd_up ;;
  feed) shift; cmd_feed "$@" ;;
  stream) shift; cmd_stream "$@" ;;
  transform) shift; cmd_transform "$@" ;;
  check) cmd_check ;;
  lag) shift; cmd_lag "$@" ;;
  incremental-check) shift; cmd_incremental_check "$@" ;;
  libra) cmd_libra ;;
  sql) shift; fons_sources; "$FONS" sql "$@" ;;
  export) shift; cmd_export "$@" ;;
  databricks) shift; cmd_databricks "$@" ;;
  all) cmd_all ;;
  down) "${COMPOSE[@]}" down ;;
  clean) "${COMPOSE[@]}" down -v; rm -rf "$LAB_STATE_DIR" ;;
  *) sed -n '2,27p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac
