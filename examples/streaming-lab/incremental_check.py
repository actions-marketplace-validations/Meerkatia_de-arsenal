"""Try every way an incremental model can go on the lab's own catalog, with made-up data.

    ./lab.sh incremental-check              # --days 1: 789,120 source rows
    ./lab.sh incremental-check --days 7     # more rows, to see where incremental pays off

Works in its own namespace `lab.libra_check` and drops it at the end; no other table is read or
written. After each change to the source it publishes, prints how the model was built and how
long that took, and compares the table with a full build (`libra publish --verify`). Exits 1 if
one differs or was built in another way than expected.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path

from libra.publish import load_spec, publish
from libra.writers import SparkWriter

SPACE = "lab.libra_check"
RAW, TABLE = f"{SPACE}.raw", f"{SPACE}.per_5m"
WINDOW = 300_000
START = 1_766_000_100_000 // WINDOW * WINDOW
STATIONS = 2_740
MODEL = f"""CREATE OR REPLACE TABLE {TABLE} USING iceberg
PARTITIONED BY (truncate(86400000, bucket_ms)) AS
SELECT station, CAST(floor(at_ms / {WINDOW}) AS BIGINT) * {WINDOW} AS bucket_ms,
  count(*) AS readings, max(bikes) AS bikes
FROM {RAW}
GROUP BY station, CAST(floor(at_ms / {WINDOW}) AS BIGINT) * {WINDOW}
HAVING count(*) < 4
"""


def readings(windows: str, stations: int = STATIONS, bikes: str = "pmod(w.id * s.id, 30)") -> str:
    return (
        f"SELECT concat('ST-', s.id) AS station, {START} + w.id * {WINDOW} + 7 AS at_ms, "
        f"CAST({bikes} AS BIGINT) AS bikes FROM range({stations}) s CROSS JOIN ({windows}) w"
    )


class OpenWriter(SparkWriter):
    """`publish` closes its writer when it ends; this one serves every case."""

    def close(self) -> None:
        pass


class Check:
    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.writer = OpenWriter(os.environ.get("LAB_SPARK_REMOTE"))
        (folder / "model.sql").write_text(MODEL)
        incremental = {"source": RAW, "time": "at_ms", "window": "5m", "bucket": "bucket_ms"}
        model = {"sql": "model.sql", "key": ["station", "bucket_ms"], "incremental": incremental}
        spec = {
            "name": "check",
            "state_dir": str(folder / "state"),
            "engine": {"type": "spark", "remote": os.environ.get("LAB_SPARK_REMOTE")},
            "models": [model],
        }
        (folder / "models.yaml").write_text(json.dumps(spec))
        self.spec = load_spec(folder / "models.yaml")
        self.failures = 0

    def sql(self, statement: str) -> None:
        self.writer.execute(statement)

    def add(self, rows: str) -> None:
        self.sql(f"INSERT INTO {RAW} {rows}")

    def expect(
        self, case: str, status: str, mode: str, verify: bool = True, **options: bool
    ) -> None:
        [done] = publish(self.spec, self.folder, writer=self.writer, **options)
        ok = (done.status, done.mode) == (status, mode)
        same = "-"
        if verify:
            [checked] = publish(self.spec, self.folder, writer=self.writer, verify=True)
            same = checked.status
            ok = ok and same == "verified"
        self.failures += not ok
        why = done.why_full or "; ".join(done.reasons)
        print(
            f"{'ok  ' if ok else 'FAIL'} {case:42} {done.status:9} {done.mode or '':11} "
            f"{done.seconds:6.1f}s  {same:9} {why}",
            flush=True,
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--days", type=int, default=1)
    windows = parser.parse_args().days * 288
    with tempfile.TemporaryDirectory(prefix="libra-check-") as tmp:
        check = Check(Path(tmp))
        check.sql(f"CREATE NAMESPACE IF NOT EXISTS {SPACE}")
        try:
            check.writer.drop(RAW)
            check.writer.drop(TABLE)
            check.sql(f"CREATE TABLE {RAW} USING iceberg AS {readings(f'range({windows})')}")
            run(check, windows)
        finally:
            check.writer.release()
            check.writer.drop(RAW)
            check.writer.drop(TABLE)
            check.sql(f"DROP TABLE IF EXISTS {SPACE}.`per_5m__libra_audit`")
            check.sql(f"DROP NAMESPACE IF EXISTS {SPACE}")
    print("all as expected" if not check.failures else f"{check.failures} case(s) failed")
    return 1 if check.failures else 0


def run(check: Check, windows: int) -> None:
    new = f"range({windows}, {windows + 2})"
    check.expect("first build", "published", "full")
    check.expect("nothing new", "unchanged", "incremental", verify=False)
    check.add(readings(new))
    check.expect("two new windows", "published", "incremental")
    check.add(readings(new, bikes="99"))
    check.expect("more rows in those windows", "published", "incremental")
    check.add(readings("SELECT id * 40 + 3 AS id FROM range(3)", stations=100, bikes="77"))
    check.expect("late rows in three old windows", "published", "incremental")
    check.add(readings(f"SELECT {windows} AS id FROM range(2)", stations=50))
    check.expect("50 keys leave their window (HAVING)", "published", "incremental")
    check.sql(f"CALL lab.system.rewrite_data_files(table => '{RAW.split('.', 1)[1]}')")
    check.add(readings(f"range({windows + 2}, {windows + 3})"))
    check.expect("source compacted, then a new window", "published", "incremental")
    check.add(readings(f"range({windows + 3}, {windows + 5})", bikes="NULL"))
    check.expect("a column NULL in new windows", "blocked", "incremental", verify=False)
    check.sql(f"DELETE FROM {RAW} WHERE bikes IS NULL")
    check.expect("source rows deleted", "published", "full")
    check.sql(f"UPDATE {TABLE} SET readings = 0 WHERE station = 'ST-1'")
    check.add(readings(f"range({windows + 3}, {windows + 4})"))
    check.expect("table edited by something else", "published", "full")
    check.expect("--full, to compare the time", "published", "full", full=True)


if __name__ == "__main__":
    sys.exit(main())
