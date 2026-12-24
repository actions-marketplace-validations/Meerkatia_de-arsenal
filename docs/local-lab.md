# Local lab: Spark on Kubernetes with TPC-H data

[한국어](local-lab.ko.md)

Guides for practicing data engineering on one PC usually suggest the same stack: kind for
Kubernetes, Spark on Kubernetes for distributed processing, MinIO for S3, Kafka or Redpanda
for streams, Ollama for a local LLM, and public or generated data at a size that hurts. This
page says where DE Arsenal stands against that list, and gives a one-command lab that runs a
real Spark job on a real Kubernetes cluster over TPC-H data, then checks the answer against
DuckDB.

## Where DE Arsenal stands

| Area | Usual local tool | Production equivalent | DE Arsenal today |
|---|---|---|---|
| Kubernetes | kind, minikube | EKS, GKE | Ballista submits to any cluster your kubeconfig reaches. The lab uses kind. |
| Distributed processing | Spark on Kubernetes | Databricks, EMR | Ballista runs a portable Gladius transform on Spark and commits it to Iceberg. Runs nightly in CI on kind. |
| Object storage | MinIO | S3, GCS | Ballista staging and Parquet inputs on any S3-compatible store; Pugio writes Parquet to `s3://` and `gs://`. |
| Table format | Iceberg REST catalog | Glue, Polaris, Unity | One Iceberg snapshot per Ballista run, tagged with the run id. |
| Large public data | NYC TLC trips | — | 19.7M NYC taxi rows in the [real-data experiments](11-real-data-experiments.md). |
| Benchmark data | TPC-H, TPC-DS generators | — | This lab: TPC-H `lineitem` at any scale factor with `tpchgen-cli`. |
| Streaming ingest | Kafka (KRaft), Redpanda | Confluent, Kinesis | Hasta streams Kafka/Redpanda topics, REST cursor APIs and a Postgres outbox in microbatches, with offsets in its own checkpoint ([Hasta README](../packages/hasta/README.md#kafka-and-redpanda)). The [streaming lab](streaming-lab.md) runs a Seoul bike feed through Redpanda and Hasta into Iceberg, then Spark. |
| Local LLM | Ollama, llama.cpp, vLLM | Commercial APIs | Augur: `AUGUR_LOCAL_BASE_URL=http://localhost:11434/v1` points it at Ollama. |
| Vector database | Qdrant, Milvus | Pinecone | Out of scope. |

## Run it

You need Docker, `kubectl`, `kind`, `uv` and Java 17 (the Spark client runs `spark-submit`
on your machine). On a Mac: `brew install kind kubectl openjdk@17`, plus Docker Desktop,
OrbStack or colima. Give Docker at least 8 GB of memory for the defaults (two executors with
2 GB each, a 1 GB driver, MinIO and the catalog), or pass `--executors 1 --executor-memory 1g`.

```bash
packages/ballista/lab/lab.sh up        # kind cluster, worker image, MinIO, Iceberg REST
packages/ballista/lab/lab.sh run 1     # TPC-H SF1: ~6M rows
packages/ballista/lab/lab.sh run 10    # SF10: ~60M rows, 2.5 GB of Parquet
packages/ballista/lab/lab.sh down      # delete the cluster
```

`run` does five things:

1. generates TPC-H `lineitem` at the scale factor with `tpchgen-cli` (once, into `.lab/tpch/`);
2. uploads the Parquet files to `s3://lake/tpch/sf<N>/lineitem/` in MinIO;
3. runs [`transform.yaml`](../packages/ballista/lab/transform.yaml) on DuckDB with `gladius run`;
4. runs the same steps with `ballista run` on Spark on Kubernetes, reading the uploaded
   Parquet pinned by its listing fingerprint and committing an Iceberg table;
5. computes TPC-H Q1 over both outputs and compares every group and sum.

It exits 1 if the engines disagree, and writes the timings and the Q1 table to
`.lab/results/sf<N>.json`.

To use a cluster you already have (minikube, Docker Desktop, OrbStack, k3s), run
`LAB_CLUSTER=current packages/ballista/lab/lab.sh up`. After changing Ballista or Gladius
code, `LAB_REBUILD=1` rebuilds the worker image.

## Results

One run each on a Linux VM with 4 vCPU (Xeon, 2.3 GHz) and 15 GB of RAM, k3s 1.33 on Docker,
Spark 3.5.3 with two executors of one core and 2 GB. The transform keeps shipped line items,
derives `disc_price` and `charge`, and selects nine columns.

| Scale | Parquet in | Rows out | DuckDB | Spark on Kubernetes | Q1 DuckDB vs Spark |
|---|---:|---:|---:|---:|---|
| SF0.1 | 20 MB | 591,856 | 0.4 s | 35.5 s | match |
| SF1 | 232 MB | 5,916,591 | 1.4 s | 50.0 s (driver pod 35.0 s) | match |
| SF10 | 2,555 MB | 59,142,609 | 10.1 s | 104.7 s | match |

The Spark time runs from `ballista run` to the committed Iceberg snapshot, so it includes
pod scheduling, JVM start, and the manifest and proof writes. The SF1 Q1 result is the
published TPC-H reference answer (for example `A|F 37734107.00 56586554400.73`).

How to read this: on one machine DuckDB is 10 to 90 times faster, and it should be. Spark
pays for coordination that only earns its keep when the data no longer fits one machine. What
the lab shows is the other half: the same YAML gives the same Q1 answer on both engines, so
moving a transform from a laptop to EKS or EMR changes where it runs, not what it computes.

## What the lab found

- **The worker image could not read `s3://` Parquet inputs.** Ballista reads Parquet through
  Hadoop's S3A connector, and the image had no `hadoop-aws` jar, so every Parquet-input run
  would have failed with a missing `S3AFileSystem` class. The nightly CI only used Iceberg
  inputs and never hit it. The image now ships `hadoop-aws` 3.3.4 and the matching AWS SDK
  bundle, and CI runs the lab at SF0.1 after the existing end-to-end test.
- **S3A settings go in through a ConfigMap.** Ballista's profile only accepts
  `spark.sql.*`, `spark.driver.*`, `spark.executor.*` and `spark.kubernetes.*` keys, so the
  lab sets the S3A endpoint with `spark.kubernetes.hadoop.configMapName` and
  [`hadoop-conf.yaml`](../packages/ballista/lab/hadoop-conf.yaml). Credentials stay in the
  pod environment.
- **Decimal widths differ between engines.** `l_extendedprice * (1 - l_discount)` is
  `DECIMAL(18,4)` in DuckDB and `DECIMAL(32,4)` in Spark; `charge` is `DECIMAL(18,6)` and
  `DECIMAL(38,6)`. Values and sums are identical, but a reader that checks the schema sees
  different types. See [08-limits.md](08-limits.md).
- **k3s and Rancher Desktop sign client certificates with EC keys,** which the Spark
  client's Kubernetes library can only read with BouncyCastle. `lab.sh up` adds those jars to
  the local Spark client.
