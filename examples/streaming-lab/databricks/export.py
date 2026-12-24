"""One day of the lab's raw tables to Parquet, and optionally into a Databricks volume.

    ./lab.sh export                      # yesterday (Seoul time), every feed with a raw table
    ./lab.sh export 2026-12-24 --upload  # and PUT the files into the Unity Catalog volume

Databricks Free Edition cannot reach the internet from its compute, so it cannot read the
Iceberg tables on R2 or MinIO itself. The server pushes instead: this script reads a day of
each raw table through fons (source `lab`, the Iceberg catalog) into
`<out>/<feed>/<feed>-<date>.parquet` and, with --upload, sends each file with the Files API
to `/Volumes/<catalog>/seoul/landing/<feed>/`. `databricks/run.py load` then COPY INTOs the
volume into Delta tables; COPY INTO skips files it already loaded, so a day exported twice is
loaded once. Export only finished days: a file re-sent with more rows is not loaded again.

Needs fons (FONS, FONS_HOME as ./lab.sh sets them). --upload needs
DATABRICKS_SERVER_HOSTNAME and DATABRICKS_TOKEN (the variables Libra's databricks engine
reads), and DATABRICKS_CATALOG (default `workspace`, Free Edition's catalog).
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import subprocess
import sys
import urllib.parse
import urllib.request
from pathlib import Path

import duckdb

FEEDS = ("bike", "commerce", "parking", "culture", "prices")
RAW = {
    "bike": "bike_status_raw",
    "commerce": "commerce_status_raw",
    "parking": "parking_status_raw",
    "culture": "culture_events_raw",
    "prices": "market_prices_raw",
}
SEOUL = dt.timezone(dt.timedelta(hours=9))
FONS = os.environ.get("FONS", "fons")


def day_bounds(day: dt.date) -> tuple[int, int]:
    start = dt.datetime.combine(day, dt.time(), SEOUL)
    return int(start.timestamp() * 1000), int((start + dt.timedelta(days=1)).timestamp() * 1000)


def export(feed: str, day: dt.date, out: Path) -> tuple[Path, int] | None:
    start, end = day_bounds(day)
    target = out / feed / f"{feed}-{day.isoformat()}.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    sql = (
        f"SELECT * FROM lab.seoul.{RAW[feed]} "
        f"WHERE observed_at_ms >= {start} AND observed_at_ms < {end} "
        "ORDER BY observed_at_ms, _kafka_partition, _kafka_offset"
    )
    done = subprocess.run(
        [FONS, "pull", sql, "-o", str(target)], capture_output=True, text=True, check=False
    )
    if done.returncode != 0:
        if "does not exist" in done.stderr or "not found" in done.stderr.lower():
            return None  # this feed has no raw table yet
        sys.exit(f"fons pull failed for {feed}: {done.stderr.strip()}")
    [(rows,)] = duckdb.sql(f"SELECT count(*) FROM read_parquet('{target}')").fetchall()
    return target, int(rows)


def upload(path: Path, feed: str) -> str:
    host = os.environ["DATABRICKS_SERVER_HOSTNAME"].removeprefix("https://").rstrip("/")
    token = os.environ["DATABRICKS_TOKEN"]
    catalog = os.environ.get("DATABRICKS_CATALOG", "workspace")
    remote = f"/Volumes/{catalog}/seoul/landing/{feed}/{path.name}"
    url = f"https://{host}/api/2.0/fs/files{urllib.parse.quote(remote)}?overwrite=true"
    request = urllib.request.Request(  # noqa: S310 - https only
        url,
        data=path.read_bytes(),
        method="PUT",
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/octet-stream"},
    )
    try:
        with urllib.request.urlopen(request, timeout=120):  # noqa: S310
            return remote
    except urllib.error.HTTPError as error:
        detail = error.read().decode(errors="replace")[:300]
        sys.exit(f"upload of {path.name} failed: HTTP {error.code} {detail}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    yesterday = (dt.datetime.now(SEOUL) - dt.timedelta(days=1)).date()
    parser.add_argument("date", nargs="?", default=yesterday.isoformat(), help="YYYY-MM-DD, Seoul")
    parser.add_argument("--feeds", default=",".join(FEEDS))
    parser.add_argument(
        "--out", default=os.path.join(os.environ.get("LAB_STATE_DIR", "."), "export")
    )
    parser.add_argument("--upload", action="store_true", help="PUT the files into the volume")
    args = parser.parse_args()

    day = dt.date.fromisoformat(args.date)
    report: dict[str, object] = {"date": day.isoformat()}
    for feed in [f.strip() for f in args.feeds.split(",") if f.strip()]:
        exported = export(feed, day, Path(args.out))
        if exported is None:
            report[feed] = "no raw table"
            continue
        path, rows = exported
        entry: dict[str, object] = {"rows": rows, "file": str(path)}
        if args.upload and rows:
            entry["volume"] = upload(path, feed)
        report[feed] = entry
    print(json.dumps(report, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
