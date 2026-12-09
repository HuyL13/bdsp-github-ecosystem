#!/usr/bin/env bash
# One-command deployment of the BDSP platform (G1 + G2):
#   kind cluster (skip with USE_EXISTING_CLUSTER=1 on k3s/cloud) -> namespace + secrets
#   -> MinIO + Postgres -> Spark image -> Spark Operator
# Re-runnable: every step is idempotent.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
# shellcheck source=_env.sh
source infra/scripts/_env.sh
preflight

CLUSTER_NAME="${CLUSTER_NAME:-bdsp}"
NS=bdsp
MINIO_SIZE="${MINIO_SIZE:-100Gi}"   # PVC size, cannot be shrunk later. Experiment cluster: MINIO_SIZE=250Gi
OPERATOR_CHART_VERSION="${OPERATOR_CHART_VERSION:-2.5.2}"

log() { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }
rand() { LC_ALL=C tr -dc 'A-Za-z0-9' </dev/urandom | head -c "${1:-24}"; }

# ---------------------------------------------------------------- cluster
if [[ "${USE_EXISTING_CLUSTER:-0}" != "1" ]]; then
  if kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
    log "kind cluster '$CLUSTER_NAME' already exists"
  else
    log "Creating kind cluster '$CLUSTER_NAME' (1 control-plane + 3 workers)"
    kind create cluster --config infra/cluster/kind-config.yaml --wait 120s
  fi
  kubectl config use-context "kind-$CLUSTER_NAME" >/dev/null
fi
kubectl get nodes -o wide

# ---------------------------------------------------------------- namespace + secrets
log "Namespace and secrets"
kubectl apply -f infra/k8s/00-namespace.yaml
if ! kubectl -n "$NS" get secret minio-creds >/dev/null 2>&1; then
  kubectl -n "$NS" create secret generic minio-creds \
    --from-literal=root-user="bdsp-admin" \
    --from-literal=root-password="$(rand 32)"
fi
if ! kubectl -n "$NS" get secret postgres-creds >/dev/null 2>&1; then
  kubectl -n "$NS" create secret generic postgres-creds \
    --from-literal=user="iceberg" \
    --from-literal=password="$(rand 32)"
fi

# ---------------------------------------------------------------- storage (G1)
log "MinIO + Postgres"
sed "s|storage: 100Gi|storage: ${MINIO_SIZE}|" infra/k8s/minio.yaml | apply_images | kubectl apply -f -
apply_images < infra/k8s/postgres.yaml | kubectl apply -f -
kubectl -n "$NS" rollout status statefulset/minio --timeout=300s
kubectl -n "$NS" rollout status statefulset/postgres --timeout=300s

# ---------------------------------------------------------------- spark image
log "Building Spark image $SPARK_IMAGE"
build_image "$SPARK_IMAGE" infra/spark/Dockerfile .
if [[ "${USE_EXISTING_CLUSTER:-0}" != "1" ]]; then
  log "Loading image into kind nodes"
  kind load docker-image "$SPARK_IMAGE" --name "$CLUSTER_NAME"
else
  echo "USE_EXISTING_CLUSTER=1: $SPARK_IMAGE must be pullable by the nodes (set REGISTRY, see infra/cluster/gke.md or k3s.md)."
fi

# ---------------------------------------------------------------- spark operator (G2)
log "Spark Operator (chart $OPERATOR_CHART_VERSION)"
helm repo add spark-operator https://kubeflow.github.io/spark-operator >/dev/null 2>&1 || true
helm repo update spark-operator >/dev/null
helm upgrade --install spark-operator spark-operator/spark-operator \
  --namespace spark-operator --create-namespace \
  --version "$OPERATOR_CHART_VERSION" \
  -f infra/spark/operator-values.yaml \
  --wait --timeout 5m

log "Done. Pods:"
kubectl -n "$NS" get pods -o wide
kubectl -n spark-operator get pods
echo
echo "Next: bash infra/scripts/check-g1.sh   (MinIO buckets + read/write)"
echo "      bash infra/scripts/check-g2.sh   (Spark on K8s -> S3A + Iceberg smoke test)"
