#!/usr/bin/env bash
# DE Arsenal local lab: Kubernetes + MinIO + Iceberg REST + Spark on one machine,
# then TPC-H data through the same transform on DuckDB and on Spark on Kubernetes.
#
#   packages/ballista/lab/lab.sh up          # cluster, worker image, MinIO, catalog
#   packages/ballista/lab/lab.sh run 1       # TPC-H SF1 (~6M rows); try 10 next
#   packages/ballista/lab/lab.sh down        # delete the cluster (keeps .lab/tpch)
#
# Needs docker, kubectl, uv and Java 17 (for spark-submit). With the default
# LAB_CLUSTER=kind it also needs kind. LAB_CLUSTER=current uses whatever cluster
# kubectl points at (minikube, Docker Desktop, OrbStack, k3s). LAB_REBUILD=1
# rebuilds the worker image after code changes.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
LAB_DIR="${LAB_DIR:-$ROOT/.lab}"
LAB_CLUSTER="${LAB_CLUSTER:-kind}"
KIND_NAME="${LAB_KIND_NAME:-ballista-lab}"
IMAGE="${BALLISTA_LAB_IMAGE:-ballista-worker:lab}"
SPARK_VERSION="${SPARK_VERSION:-3.5.3}"
MINIO_PORT="${LAB_MINIO_PORT:-19000}"
REST_PORT="${LAB_REST_PORT:-18181}"
NAMESPACE=ballista-e2e
# BouncyCastle lets the Spark client read EC client keys (k3s, Rancher Desktop).
BC_VERSION=1.78.1

say() { printf '[lab] %s\n' "$*"; }
die() { printf '[lab] %s\n' "$*" >&2; exit 1; }

need() {
  command -v "$1" >/dev/null 2>&1 || die "$1 is not installed. $2"
}

check_tools() {
  need docker "Install Docker Desktop, OrbStack or colima."
  need kubectl "brew install kubectl"
  need uv "curl -LsSf https://astral.sh/uv/install.sh | sh"
  if [ "$LAB_CLUSTER" = kind ]; then need kind "brew install kind"; fi
  java -version >/dev/null 2>&1 || die "Java 17 is needed for spark-submit: brew install openjdk@17 (then follow brew's PATH hint)."
  docker info >/dev/null 2>&1 || die "Docker is not running."
}

cluster_up() {
  case "$LAB_CLUSTER" in
    kind)
      if ! kind get clusters 2>/dev/null | grep -qx "$KIND_NAME"; then
        say "creating kind cluster $KIND_NAME"
        kind create cluster --name "$KIND_NAME"
      fi
      kubectl config use-context "kind-$KIND_NAME" >/dev/null
      ;;
    current)
      say "using the current kubectl context: $(kubectl config current-context)"
      ;;
    *) die "LAB_CLUSTER must be kind or current" ;;
  esac
}

build_image() {
  if [ "${LAB_REBUILD:-0}" != 1 ] && docker image inspect "$IMAGE" >/dev/null 2>&1; then
    say "reusing image $IMAGE (LAB_REBUILD=1 rebuilds it)"
    return
  fi
  say "building the Spark worker image $IMAGE (Spark $SPARK_VERSION, Iceberg, S3A)"
  local wheels="$ROOT/packages/ballista/docker/wheels"
  rm -rf "$wheels"
  for package in arsenal-core de-gladius de-ballista; do
    (cd "$ROOT" && uv build -q --package "$package" --wheel --out-dir "$wheels")
  done
  docker build -q --build-arg SPARK_VERSION="$SPARK_VERSION" -t "$IMAGE" "$ROOT/packages/ballista/docker" >/dev/null
}

load_image() {
  local context
  context="$(kubectl config current-context)"
  if [ "$LAB_CLUSTER" = kind ]; then
    kind load docker-image "$IMAGE" --name "$KIND_NAME"
  elif [[ "$context" == kind-* ]]; then
    kind load docker-image "$IMAGE" --name "${context#kind-}"
  elif [ "$context" = minikube ]; then
    minikube image load "$IMAGE"
  else
    say "context $context: assuming the cluster sees local Docker images (Docker Desktop, OrbStack, k3s --docker)"
  fi
}

spark_client() {
  if [ -x "$LAB_DIR/spark/bin/spark-submit" ]; then return; fi
  say "copying the worker image's Spark client to $LAB_DIR/spark"
  local container
  container="$(docker create "$IMAGE")"
  docker cp "$container:/opt/spark" "$LAB_DIR/spark" >/dev/null
  docker rm "$container" >/dev/null
  local maven=https://repo1.maven.org/maven2/org/bouncycastle
  for artifact in bcprov bcpkix bcutil; do
    curl -fsSLo "$LAB_DIR/spark/jars/$artifact-jdk18on-$BC_VERSION.jar" \
      "$maven/$artifact-jdk18on/$BC_VERSION/$artifact-jdk18on-$BC_VERSION.jar"
  done
}

fixtures() {
  say "deploying MinIO and the Iceberg REST catalog"
  kubectl apply -f "$ROOT/packages/ballista/e2e/cluster.yaml" >/dev/null
  kubectl apply -f "$ROOT/packages/ballista/lab/hadoop-conf.yaml" >/dev/null
  kubectl -n "$NAMESPACE" rollout status deploy/minio --timeout=300s >/dev/null
  kubectl -n "$NAMESPACE" rollout status deploy/iceberg-rest --timeout=300s >/dev/null
}

stop_forwards() {
  if [ -f "$LAB_DIR/forward.pids" ]; then
    while read -r pid; do kill "$pid" 2>/dev/null || true; done < "$LAB_DIR/forward.pids"
    rm -f "$LAB_DIR/forward.pids"
  fi
}

forwards_alive() {
  curl -fs "http://127.0.0.1:$MINIO_PORT/minio/health/ready" >/dev/null 2>&1 \
    && curl -fs "http://127.0.0.1:$REST_PORT/v1/config" >/dev/null 2>&1
}

start_forwards() {
  forwards_alive && return
  stop_forwards
  kubectl -n "$NAMESPACE" port-forward svc/minio "$MINIO_PORT:9000" > "$LAB_DIR/forward-minio.log" 2>&1 &
  echo $! >> "$LAB_DIR/forward.pids"
  kubectl -n "$NAMESPACE" port-forward svc/iceberg-rest "$REST_PORT:8181" > "$LAB_DIR/forward-rest.log" 2>&1 &
  echo $! >> "$LAB_DIR/forward.pids"
  for _ in $(seq 30); do forwards_alive && return; sleep 1; done
  die "port-forwards did not come up; see $LAB_DIR/forward-*.log"
}

write_env() {
  local server
  server="$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}')"
  cat > "$LAB_DIR/env.sh" <<EOF
# Written by lab.sh up. Test-only credentials for the throwaway lab (e2e/cluster.yaml).
export KUBECONFIG="${KUBECONFIG:-$HOME/.kube/config}"
export K8S_MASTER="k8s://$server"
export SPARK_HOME="$LAB_DIR/spark"
export PATH="$LAB_DIR/spark/bin:\$PATH"
export AWS_ACCESS_KEY_ID=ballista
export AWS_SECRET_ACCESS_KEY=ballista-e2e-only
export AWS_REGION=us-east-1
export AWS_ENDPOINT=http://127.0.0.1:$MINIO_PORT
export AWS_ALLOW_HTTP=true
export ICEBERG_REST_URI=http://127.0.0.1:$REST_PORT
export BALLISTA_LAB_IMAGE="$IMAGE"
EOF
}

up() {
  check_tools
  mkdir -p "$LAB_DIR"
  cluster_up
  build_image
  load_image
  spark_client
  fixtures
  start_forwards
  write_env
  say "ready. Next: packages/ballista/lab/lab.sh run 1"
}

run() {
  [ -f "$LAB_DIR/env.sh" ] || die "run 'lab.sh up' first"
  local sf="${1:-1}"
  shift || true
  # shellcheck disable=SC1091
  . "$LAB_DIR/env.sh"
  start_forwards
  cd "$ROOT"
  uv run -q --with "pyiceberg[pyarrow]==0.9.1" \
    python packages/ballista/lab/run_lab.py --sf "$sf" --work "$LAB_DIR" "$@"
}

down() {
  stop_forwards
  if [ "$LAB_CLUSTER" = kind ]; then
    kind delete cluster --name "$KIND_NAME"
  else
    kubectl delete namespace "$NAMESPACE" --ignore-not-found
  fi
  rm -f "$LAB_DIR/env.sh"
  say "cluster removed. Generated TPC-H files stay in $LAB_DIR/tpch (rm -rf $LAB_DIR to drop them)."
}

case "${1:-}" in
  up) up ;;
  run) shift; run "$@" ;;
  down) down ;;
  *) sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac
