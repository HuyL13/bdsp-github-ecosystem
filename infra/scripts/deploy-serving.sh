#!/usr/bin/env bash
# Serving layer: Trino (G4) + Superset (G5). Run after deploy.sh. Idempotent.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
# shellcheck source=_env.sh
source infra/scripts/_env.sh
preflight
NS=bdsp
CLUSTER_NAME="${CLUSTER_NAME:-bdsp}"
TRINO_CHART_VERSION="${TRINO_CHART_VERSION:-1.45.0}"
log() { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }
rand() { LC_ALL=C tr -dc 'A-Za-z0-9' </dev/urandom | head -c "${1:-24}" || true; }
psql_do() { kubectl -n $NS exec -i postgres-0 -- sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d iceberg -tA'; }

log "Trino (chart $TRINO_CHART_VERSION)"
helm repo add trino https://trinodb.github.io/charts >/dev/null 2>&1 || true
helm repo update trino >/dev/null
helm upgrade --install trino trino/trino --namespace $NS --version "$TRINO_CHART_VERSION" \
  -f infra/trino/values.yaml --wait --timeout 10m

log "Superset"
if ! kubectl -n $NS get secret superset-creds >/dev/null 2>&1; then
  kubectl -n $NS create secret generic superset-creds \
    --from-literal=secret-key="$(rand 48)" --from-literal=admin-password="$(rand 20)"
fi
exists=$(echo "SELECT 1 FROM pg_database WHERE datname='superset'" | psql_do)
[[ "$exists" == 1 ]] || echo "CREATE DATABASE superset" | psql_do
build_image "$SUPERSET_IMAGE" Dockerfile infra/superset
if [[ "${USE_EXISTING_CLUSTER:-0}" != "1" ]]; then
  kind load docker-image $SUPERSET_IMAGE --name "$CLUSTER_NAME"
else
  echo "USE_EXISTING_CLUSTER=1: $SUPERSET_IMAGE must be pullable by the nodes (set REGISTRY, see infra/cluster/gke.md)."
fi
apply_images < infra/superset/superset.yaml | kubectl apply -f -
kubectl -n $NS rollout status deploy/superset --timeout=900s

log "Done"
echo "Next: bash infra/scripts/check-g4.sh && bash infra/scripts/check-g5.sh"
echo "UI:   bash infra/scripts/ui.sh"
