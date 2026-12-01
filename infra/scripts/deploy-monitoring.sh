#!/usr/bin/env bash
# Prometheus + Grafana for experiment measurements. Idempotent.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
# shellcheck source=_env.sh
source infra/scripts/_env.sh
preflight
CHART_VERSION="${KPS_CHART_VERSION:-94.3.0}"
rand() { LC_ALL=C tr -dc 'A-Za-z0-9' </dev/urandom | head -c "${1:-20}" || true; }
kubectl create namespace monitoring --dry-run=client -o yaml | kubectl apply -f - >/dev/null
if ! kubectl -n monitoring get secret grafana-creds >/dev/null 2>&1; then
  kubectl -n monitoring create secret generic grafana-creds \
    --from-literal=admin-user=admin --from-literal=admin-password="$(rand)"
fi
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts >/dev/null 2>&1 || true
helm repo update prometheus-community >/dev/null
helm upgrade --install monitoring prometheus-community/kube-prometheus-stack -n monitoring \
  --version "$CHART_VERSION" -f infra/monitoring/values.yaml --wait --timeout 10m
kubectl -n monitoring get pods
echo "UI: bash infra/scripts/ui.sh  (Grafana dashboard 'Kubernetes / Compute Resources / Namespace (Pods)', namespace bdsp)"
