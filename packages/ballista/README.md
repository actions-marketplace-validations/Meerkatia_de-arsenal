# Ballista

Ballista is the capability-gated remote execution boundary for portable Gladius
`LogicalPlan v1` transforms.  The base install contains profiles, immutable run
manifests, lifecycle interfaces, and a Spark-on-Kubernetes adapter; it does not
install or start Spark, Kubernetes, an object store, or an Iceberg catalog.

The v1 skeleton intentionally refuses production submission unless all inputs
have immutable versions, remote environment checks pass, and the output advertises
an atomic, concurrent-writer-safe commit (currently an Iceberg catalog or an
explicit transactional database output). Raw object-store Parquet is never
presented as exactly-once or atomically published.

```text
ballista plan transform.yaml --profile ballista-k8s.yaml --input-version <snapshot>
ballista run transform.yaml --profile ballista-k8s.yaml --input-version <snapshot>
ballista status <run-id> --state-dir .arsenal
ballista reconcile <run-id> --profile ballista-k8s.yaml --state-dir .arsenal
ballista cancel <run-id> --profile ballista-k8s.yaml --state-dir .arsenal
```

To try the whole path on one machine (kind, MinIO, an Iceberg REST catalog and Spark, with
TPC-H data checked against DuckDB), see [lab/](https://github.com/Meerkatia/de-arsenal/tree/main/packages/ballista/lab) and
[docs/local-lab.md](https://github.com/Meerkatia/de-arsenal/blob/main/docs/local-lab.md):

```text
packages/ballista/lab/lab.sh up
packages/ballista/lab/lab.sh run 1
```

`plan` performs static checks. `run`, `reconcile`, and `cancel` also require a
configured remote immutable blob adapter and verified cluster probe; the base CLI
reports that missing integration instead of pretending a local file write is a
production commit.
