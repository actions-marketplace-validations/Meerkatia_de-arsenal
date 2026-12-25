"""Load the exported days into Delta tables on Databricks, and build the same models there.

    ./lab.sh databricks setup     # schema `seoul` and volume `landing` in DATABRICKS_CATALOG
    ./lab.sh databricks load      # COPY INTO <feed>_status_raw from /Volumes/.../landing/<feed>/
    ./lab.sh databricks load --day 2026-12-24   # replace one re-exported day
    ./lab.sh databricks models    # the lab's sql/*.sql, run on the SQL warehouse

Runs each statement through the SQL Statement Execution API on the warehouse that
DATABRICKS_HTTP_PATH names, with DATABRICKS_SERVER_HOSTNAME and DATABRICKS_TOKEN: the same
three variables Libra's databricks engine reads, so `libra diff --engine databricks` then
reads the tables built here. DATABRICKS_CATALOG defaults to `workspace` (Free Edition).

The model files are the ones Spark runs on the server; only `lab.seoul.` becomes
`<catalog>.seoul.`, and `USING iceberg` and its partitions go (Delta is the default).
COPY INTO keeps a list of the files it loaded, so `load` can run after every export: a file is
loaded once. A day exported again (the same file name, more rows) is skipped by a plain
`load`; `load --day` deletes that day's rows and loads its files again with COPY INTO's force
option.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
FEEDS = ("bike", "commerce", "parking", "culture", "prices")
RAW = {
    "bike": "bike_status_raw",
    "commerce": "commerce_status_raw",
    "parking": "parking_status_raw",
    "culture": "culture_events_raw",
    "prices": "market_prices_raw",
}
MODELS = {
    "bike": ("bike_station_5m", "bike_shortage"),
    "commerce": ("commerce_area_10m", "commerce_type_10m"),
    "parking": ("parking_free_5m",),
    "culture": ("culture_events_current",),
    "prices": ("market_prices_latest",),
}


class Warehouse:
    def __init__(self) -> None:
        missing = [
            v
            for v in ("DATABRICKS_SERVER_HOSTNAME", "DATABRICKS_HTTP_PATH", "DATABRICKS_TOKEN")
            if not os.environ.get(v)
        ]
        if missing:
            sys.exit(f"set {', '.join(missing)}")
        host = os.environ["DATABRICKS_SERVER_HOSTNAME"].removeprefix("https://").rstrip("/")
        self.base = f"https://{host}/api/2.0/sql/statements"
        self.token = os.environ["DATABRICKS_TOKEN"]
        self.warehouse_id = os.environ["DATABRICKS_HTTP_PATH"].rstrip("/").rsplit("/", 1)[-1]

    def _call(self, url: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        request = urllib.request.Request(  # noqa: S310 - https only
            url,
            data=json.dumps(body).encode() if body is not None else None,
            method="POST" if body is not None else "GET",
            headers={"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(request, timeout=90) as response:  # noqa: S310
                return json.load(response)
        except urllib.error.HTTPError as error:
            detail = error.read().decode(errors="replace")[:400]
            sys.exit(f"Databricks API: HTTP {error.code} {detail}")

    def run(self, statement: str) -> list[list[Any]]:
        """One statement, waited for; the rows of its first result chunk."""

        answer = self._call(
            self.base,
            {
                "warehouse_id": self.warehouse_id,
                "statement": statement,
                "wait_timeout": "50s",
                "on_wait_timeout": "CONTINUE",
            },
        )
        while answer["status"]["state"] in ("PENDING", "RUNNING"):
            time.sleep(3)
            answer = self._call(f"{self.base}/{answer['statement_id']}")
        state = answer["status"]["state"]
        if state != "SUCCEEDED":
            message = answer["status"].get("error", {}).get("message", state)
            sys.exit(f"statement failed ({state}): {message}\n  {statement.splitlines()[0]}")
        return answer.get("result", {}).get("data_array", []) or []


def day_bounds(day: dt.date) -> tuple[int, int]:
    """A Seoul-time day in epoch milliseconds, as export.py cuts it."""

    start = dt.datetime.combine(day, dt.time(), dt.timezone(dt.timedelta(hours=9)))
    return int(start.timestamp() * 1000), int((start + dt.timedelta(days=1)).timestamp() * 1000)


def model_sql(name: str, catalog: str) -> str:
    text = (HERE.parent / "sql" / f"{name}.sql").read_text()
    text = re.sub(r" USING iceberg(\nPARTITIONED BY \(.*\)(?= AS\n))?", "", text)
    return text.replace("lab.seoul.", f"{catalog}.seoul.")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("step", choices=("setup", "load", "models", "counts"))
    parser.add_argument("--feeds", default=",".join(FEEDS))
    parser.add_argument("--day", help="load: replace this day (YYYY-MM-DD, Seoul time)")
    args = parser.parse_args()
    catalog = os.environ.get("DATABRICKS_CATALOG", "workspace")
    feeds = [f.strip() for f in args.feeds.split(",") if f.strip()]
    warehouse = Warehouse()
    report: dict[str, Any] = {"step": args.step, "catalog": catalog}

    if args.step == "setup":
        warehouse.run(f"CREATE SCHEMA IF NOT EXISTS {catalog}.seoul")
        warehouse.run(f"CREATE VOLUME IF NOT EXISTS {catalog}.seoul.landing")
        report["volume"] = f"/Volumes/{catalog}/seoul/landing"
    elif args.step == "load":
        for feed in feeds:
            table = f"{catalog}.seoul.{RAW[feed]}"
            source = f"/Volumes/{catalog}/seoul/landing/{feed}/"
            options = "'mergeSchema' = 'true'"
            files = ""
            warehouse.run(f"CREATE TABLE IF NOT EXISTS {table}")
            if args.day:
                start, end = day_bounds(dt.date.fromisoformat(args.day))
                if warehouse.run(f"SHOW COLUMNS IN {table}"):  # an empty new table has none
                    warehouse.run(
                        f"DELETE FROM {table} "
                        f"WHERE observed_at_ms >= {start} AND observed_at_ms < {end}"
                    )
                files = f"FILES = ('{feed}-{args.day}.parquet') "
                options += ", 'force' = 'true'"
            rows = warehouse.run(
                f"COPY INTO {table} FROM '{source}' FILEFORMAT = PARQUET {files}"
                f"FORMAT_OPTIONS ('mergeSchema' = 'true') COPY_OPTIONS ({options})"
            )
            # COPY INTO answers num_affected_rows, num_inserted_rows.
            report[feed] = {"inserted": int(rows[0][1]) if rows and len(rows[0]) > 1 else 0}
    elif args.step == "models":
        for feed in feeds:
            for model in MODELS[feed]:
                warehouse.run(model_sql(model, catalog))
                [[count]] = warehouse.run(f"SELECT count(*) FROM {catalog}.seoul.{model}")
                report[model] = int(count)
    else:
        for feed in feeds:
            [[count]] = warehouse.run(f"SELECT count(*) FROM {catalog}.seoul.{RAW[feed]}")
            report[feed] = int(count)
    print(json.dumps(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
