"""Run one TPC-H transform on DuckDB and on Spark on Kubernetes, then compare.

Start the lab first (``packages/ballista/lab/lab.sh up``); ``lab.sh run`` calls
this script with the right environment. Steps:

1. generate TPC-H ``lineitem`` at the chosen scale factor with ``tpchgen-cli``
   (skipped when the files are already there);
2. upload the Parquet files to ``s3://lake/tpch/sf<N>/lineitem/`` in MinIO;
3. run ``transform.yaml`` locally with Gladius (DuckDB, one process);
4. run the same steps with ``ballista run`` on Spark on Kubernetes, reading the
   uploaded Parquet and committing an Iceberg table, and reconcile until done;
5. compute the TPC-H Q1 aggregates over both outputs and compare them.

It exits 1 when the two engines disagree, so the lab doubles as a large-data
equivalence check for the portable plan.
"""

from __future__ import annotations

import argparse
import importlib
import json
import math
import os
import shutil
import subprocess
import sys
import time
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb

# pyarrow ships no type stubs; keep strict type checking quiet the same way e2e does.
pafs: Any = importlib.import_module("pyarrow.fs")
pads: Any = importlib.import_module("pyarrow.dataset")

HERE = Path(__file__).resolve().parent
E2E = HERE.parent / "e2e"
NAMESPACE = "ballista-e2e"
OUTPUT_TABLE = "lab.lineitem_priced"
LAKE_BUCKET = "lake"
TIMEOUT_SECONDS = 3600
# TPC-H Q1 over the transform's output: what both engines must agree on.
Q1 = """
SELECT l_returnflag, l_linestatus,
       count(*) AS count_order,
       sum(l_quantity) AS sum_qty,
       sum(l_extendedprice) AS sum_base_price,
       sum(disc_price) AS sum_disc_price,
       sum(charge) AS sum_charge,
       sum(l_discount) AS sum_disc
FROM out
GROUP BY ALL
ORDER BY l_returnflag, l_linestatus
"""


def log(message: str) -> None:
    print(f"[lab] {message}", flush=True)


def sf_label(sf: float) -> str:
    return f"{sf:g}".replace(".", "_")


def s3_fs() -> Any:
    endpoint = os.environ["AWS_ENDPOINT"]
    scheme, _, host = endpoint.partition("://")
    return pafs.S3FileSystem(
        access_key=os.environ["AWS_ACCESS_KEY_ID"],
        secret_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        region=os.environ.get("AWS_REGION", "us-east-1"),
        endpoint_override=host,
        scheme=scheme or "http",
        allow_bucket_creation=True,
    )


# 1. data -------------------------------------------------------------------


def generate(sf: float, work: Path) -> list[Path]:
    target = work / "tpch" / f"sf{sf_label(sf)}"
    files = sorted((target / "lineitem").glob("*.parquet"))
    if files:
        log(f"TPC-H SF{sf:g} lineitem already generated ({len(files)} files)")
        return files
    parts = max(1, math.ceil(sf * 4))
    log(f"generating TPC-H SF{sf:g} lineitem in {parts} Parquet files with tpchgen-cli")
    started = time.perf_counter()
    subprocess.run(
        [
            "uvx",
            "tpchgen-cli",
            "parquet",
            "-s",
            f"{sf:g}",
            "--tables=lineitem",
            f"--parts={parts}",
            f"--output-dir={target}",
        ],
        check=True,
    )
    files = sorted((target / "lineitem").glob("*.parquet"))
    log(f"generated {len(files)} files in {time.perf_counter() - started:.1f}s")
    return files


def upload(files: list[Path], sf: float) -> str:
    fs: Any = s3_fs()
    prefix = f"{LAKE_BUCKET}/tpch/sf{sf_label(sf)}/lineitem"
    fs.create_dir(LAKE_BUCKET)
    remote: dict[str, int] = {
        info.base_name: info.size
        for info in fs.get_file_info(pafs.FileSelector(prefix, allow_not_found=True))
    }
    started = time.perf_counter()
    sent = 0
    for path in files:
        if remote.get(path.name) == path.stat().st_size:
            continue
        with path.open("rb") as src, fs.open_output_stream(f"{prefix}/{path.name}") as dst:
            shutil.copyfileobj(src, dst, length=8 << 20)
        sent += 1
    seconds = time.perf_counter() - started
    log(f"uploaded {sent} of {len(files)} files to s3://{prefix} in {seconds:.1f}s")
    return f"s3://{prefix}"


# 2. engines ----------------------------------------------------------------


def transform_text(input_uri: str, output_uri: str) -> str:
    text = (HERE / "transform.yaml").read_text(encoding="utf-8")
    text = text.replace("input: ./placeholder", f"input: {input_uri}", 1)
    return text.replace("output: ./placeholder", f"output: {output_uri}", 1)


def run_duckdb(files: list[Path], work: Path, sf: float) -> tuple[Path, float]:
    out = work / "out" / f"duckdb-sf{sf_label(sf)}"
    shutil.rmtree(out, ignore_errors=True)
    spec = work / f"transform-duckdb-sf{sf_label(sf)}.yaml"
    spec.write_text(transform_text(str(files[0].parent), str(out)), encoding="utf-8")
    log("running the transform on DuckDB (gladius run)")
    started = time.perf_counter()
    subprocess.run(["gladius", "run", str(spec)], check=True, stdout=subprocess.DEVNULL)
    elapsed = time.perf_counter() - started
    log(f"DuckDB finished in {elapsed:.1f}s")
    return out, elapsed


def catalog() -> Any:
    pyiceberg_catalog: Any = importlib.import_module("pyiceberg.catalog")
    return pyiceberg_catalog.load_catalog(
        "lab",
        type="rest",
        uri=os.environ["ICEBERG_REST_URI"],
        **{
            "s3.endpoint": os.environ["AWS_ENDPOINT"],
            "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
            "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
            "s3.region": os.environ.get("AWS_REGION", "us-east-1"),
        },
    )


def write_profile(path: Path, args: argparse.Namespace) -> None:
    in_cluster_rest = "http://iceberg-rest:8181"
    in_cluster_s3 = "http://minio:9000"
    template = str(E2E / "pod-template.yaml")
    conf: dict[str, str] = {
        "spark.kubernetes.driver.podTemplateFile": template,
        "spark.kubernetes.executor.podTemplateFile": template,
        "spark.kubernetes.hadoop.configMapName": "ballista-lab-hadoop",
        "spark.driver.memory": args.driver_memory,
        "spark.sql.extensions": (
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        ),
        "spark.sql.catalog.arsenal": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.arsenal.type": "rest",
        "spark.sql.catalog.arsenal.uri": in_cluster_rest,
        "spark.sql.catalog.arsenal.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "spark.sql.catalog.arsenal.s3.endpoint": in_cluster_s3,
        "spark.sql.catalog.arsenal.s3.path-style-access": "true",
    }
    profile = {
        "backend": "spark_kubernetes",
        "cluster": {
            "context_env": "KUBECONFIG",
            "namespace": NAMESPACE,
            "driver_image": args.image,
            # Locally loaded images have no registry digest.
            "allow_mutable_image": True,
            "service_account": "ballista",
            "master_env": "K8S_MASTER",
        },
        "storage": {
            "staging_uri": "s3://staging/ballista",
            "iceberg_catalog": {"type": "rest", "uri_env": "ICEBERG_REST_URI"},
        },
        "spark": {
            "executor_instances": args.executors,
            "executor_cores": args.executor_cores,
            "executor_memory": args.executor_memory,
            "conf": conf,
        },
    }
    path.write_text(json.dumps(profile, indent=2), encoding="utf-8")


def ballista(*args: str) -> dict[str, Any]:
    completed = subprocess.run(["ballista", *args], capture_output=True, text=True, check=False)
    sys.stderr.write(completed.stderr)
    if completed.returncode != 0:
        print(completed.stdout)
        raise SystemExit(f"ballista {args[0]} failed with exit code {completed.returncode}")
    return json.loads(completed.stdout) if completed.stdout.strip() else {}


def driver_seconds(run_id: str) -> float | None:
    """Driver container start to finish, i.e. Spark time without pod scheduling."""

    for _ in range(15):
        seconds = _driver_seconds_once(run_id)
        if seconds is not None:
            return seconds
        time.sleep(2)
    return None


def _driver_seconds_once(run_id: str) -> float | None:
    completed = subprocess.run(
        [
            "kubectl",
            "-n",
            NAMESPACE,
            "get",
            "pods",
            "-l",
            f"de-arsenal.io/run-id={run_id},spark-role=driver",
            "-o",
            "json",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        return None
    for pod in json.loads(completed.stdout).get("items", []):
        for status in pod.get("status", {}).get("containerStatuses", []):
            done = status.get("state", {}).get("terminated")
            if done and done.get("startedAt") and done.get("finishedAt"):
                start = datetime.fromisoformat(done["startedAt"].replace("Z", "+00:00"))
                end = datetime.fromisoformat(done["finishedAt"].replace("Z", "+00:00"))
                return (end - start).total_seconds()
    return None


def run_spark(
    input_uri: str, work: Path, sf: float, args: argparse.Namespace
) -> tuple[str, float, float | None]:
    catalog().create_namespace_if_not_exists("lab")
    spec = work / f"transform-spark-sf{sf_label(sf)}.yaml"
    spec.write_text(transform_text(input_uri, f"iceberg://{OUTPUT_TABLE}"), encoding="utf-8")
    profile = work / "profile.json"
    write_profile(profile, args)
    state = work / "state"

    plan = ballista(
        "plan", str(spec), "--profile", str(profile), "--input-version", "auto", "--probe"
    )
    if not plan.get("preflight", {}).get("ready"):
        raise SystemExit(f"preflight not ready: {json.dumps(plan.get('preflight'), indent=2)}")
    run_id = f"lab-sf{sf_label(sf)}-{uuid.uuid4().hex[:8]}"
    shape = f"{args.executors} executor(s) x {args.executor_cores} core, {args.executor_memory}"
    log(f"submitting {run_id} to Spark on Kubernetes ({shape})")
    started = time.perf_counter()
    ballista(
        "run",
        str(spec),
        "--profile",
        str(profile),
        "--input-version",
        "auto",
        "--state-dir",
        str(state),
        "--run-id",
        run_id,
    )
    deadline = time.monotonic() + TIMEOUT_SECONDS
    while True:
        record = ballista("reconcile", run_id, "--profile", str(profile), "--state-dir", str(state))
        status = record.get("status")
        if status == "succeeded":
            break
        if status in {"failed", "cancelled", "lost"} or time.monotonic() > deadline:
            raise SystemExit(f"run did not succeed: {json.dumps(record, indent=2)}")
        time.sleep(5)
    elapsed = time.perf_counter() - started
    driver = driver_seconds(run_id)
    shown = f", driver pod {driver:.1f}s" if driver is not None else ""
    log(f"Spark on Kubernetes succeeded in {elapsed:.1f}s (submit to committed{shown})")
    return run_id, elapsed, driver


# 3. compare ----------------------------------------------------------------


def q1(con: duckdb.DuckDBPyConnection) -> tuple[list[str], list[tuple[Any, ...]]]:
    result = con.execute(Q1)
    columns = [d[0] for d in result.description]
    return columns, result.fetchall()


def duckdb_q1(out: Path) -> tuple[list[str], list[tuple[Any, ...]], dict[str, str]]:
    con = duckdb.connect()
    con.execute(f"CREATE VIEW out AS SELECT * FROM read_parquet('{out}/**/*.parquet')")
    types = {row[0]: row[1] for row in con.execute("DESCRIBE out").fetchall()}
    columns, rows = q1(con)
    return columns, rows, types


def spark_q1(run_id: str) -> tuple[list[str], list[tuple[Any, ...]], dict[str, str]]:
    table = catalog().load_table(OUTPUT_TABLE)
    snapshot = table.current_snapshot()
    if snapshot is None or snapshot.summary is None:
        raise SystemExit("Spark output table has no snapshot")
    summary: Any = snapshot.summary
    properties: Any = getattr(summary, "additional_properties", summary)
    if properties.get("de-arsenal.run-id") != run_id:
        raise SystemExit(f"current snapshot is not from {run_id}")
    paths = [task.file.file_path.removeprefix("s3://") for task in table.scan().plan_files()]
    dataset: Any = pads.dataset(paths, format="parquet", filesystem=s3_fs())
    con = duckdb.connect()
    con.register("out", dataset)
    types = {row[0]: row[1] for row in con.execute("DESCRIBE out").fetchall()}
    columns, rows = q1(con)
    return columns, rows, types


def same(a: Any, b: Any) -> bool:
    if isinstance(a, str) or isinstance(b, str):
        return a == b
    if Decimal(str(a)) == Decimal(str(b)):
        return True
    return abs(float(a) - float(b)) <= 1e-9 * max(abs(float(a)), 1.0)


def compare(left: list[tuple[Any, ...]], right: list[tuple[Any, ...]]) -> list[str]:
    problems: list[str] = []
    if len(left) != len(right):
        problems.append(f"group count differs: {len(left)} vs {len(right)}")
    for a, b in zip(left, right, strict=False):
        for i, (x, y) in enumerate(zip(a, b, strict=True)):
            if not same(x, y):
                problems.append(f"group {a[:2]} column {i}: duckdb={x} spark={y}")
    return problems


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--sf", type=float, default=1.0, help="TPC-H scale factor (1 = ~6M rows)")
    parser.add_argument("--work", type=Path, default=Path(".lab"))
    default_image = os.environ.get("BALLISTA_LAB_IMAGE", "ballista-worker:lab")
    parser.add_argument("--image", default=default_image)
    parser.add_argument("--executors", type=int, default=2)
    parser.add_argument("--executor-cores", type=int, default=1)
    parser.add_argument("--executor-memory", default="2g")
    parser.add_argument("--driver-memory", default="1g")
    args = parser.parse_args()
    work = args.work.resolve()
    work.mkdir(parents=True, exist_ok=True)

    files = generate(args.sf, work)
    input_bytes = sum(p.stat().st_size for p in files)
    input_uri = upload(files, args.sf)
    duck_out, duck_seconds = run_duckdb(files, work, args.sf)
    run_id, spark_seconds, driver = run_spark(input_uri, work, args.sf, args)

    columns, duck_rows, duck_types = duckdb_q1(duck_out)
    _, spark_rows, spark_types = spark_q1(run_id)
    problems = compare(duck_rows, spark_rows)
    rows_out = sum(int(r[2]) for r in duck_rows)

    print()
    print(f"TPC-H SF{args.sf:g}: {input_bytes / 1e6:,.0f} MB Parquet in, {rows_out:,} rows out")
    print(f"  DuckDB (one process)        {duck_seconds:8.1f}s")
    driver_text = f"   (driver pod {driver:.1f}s)" if driver is not None else ""
    print(f"  Spark on Kubernetes         {spark_seconds:8.1f}s{driver_text}")
    print()
    print("  " + " | ".join(columns))
    for row in duck_rows:
        print("  " + " | ".join(str(v) for v in row))
    type_diffs = {
        k: (duck_types.get(k), spark_types.get(k))
        for k in sorted(set(duck_types) | set(spark_types))
        if duck_types.get(k) != spark_types.get(k)
    }
    if type_diffs:
        print()
        print("  column types that differ (DuckDB vs Spark output):")
        for name, (left, right) in type_diffs.items():
            print(f"    {name}: {left} vs {right}")
    print()
    verdict = "MATCH" if not problems else "MISMATCH"
    print(f"  Q1 aggregates, DuckDB vs Spark: {verdict}")
    for problem in problems:
        print(f"    {problem}")

    results = work / "results"
    results.mkdir(exist_ok=True)
    report = {
        "at": datetime.now(UTC).isoformat(timespec="seconds"),
        "scale_factor": args.sf,
        "input_files": len(files),
        "input_bytes": input_bytes,
        "rows_out": rows_out,
        "duckdb_seconds": round(duck_seconds, 2),
        "spark_seconds": round(spark_seconds, 2),
        "spark_driver_seconds": None if driver is None else round(driver, 2),
        "spark": {
            "executors": args.executors,
            "executor_cores": args.executor_cores,
            "executor_memory": args.executor_memory,
        },
        "run_id": run_id,
        "match": not problems,
        "problems": problems,
        "type_differences": {k: list(v) for k, v in type_diffs.items()},
        "q1": [[str(v) for v in row] for row in duck_rows],
    }
    path = results / f"sf{sf_label(args.sf)}.json"
    path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"  saved {path}")
    return 0 if not problems else 1


if __name__ == "__main__":
    raise SystemExit(main())
