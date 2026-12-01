#!/usr/bin/env bash
# Port-forward the web UIs (Ctrl+C to stop) and print the logins.
set -euo pipefail
sec() { kubectl -n "$1" get secret "$2" -o jsonpath="{.data.$3}" 2>/dev/null | base64 -d; }
trap 'kill $(jobs -p) 2>/dev/null' EXIT
echo "Superset    http://localhost:8088   admin / $(sec bdsp superset-creds admin-password)"
kubectl -n bdsp port-forward svc/superset 8088:8088 >/dev/null &
echo "Trino       http://localhost:8080   (any user name)"
kubectl -n bdsp port-forward svc/trino 8080:8080 >/dev/null &
echo "MinIO       http://localhost:9001   $(sec bdsp minio-creds root-user) / $(sec bdsp minio-creds root-password)"
kubectl -n bdsp port-forward svc/minio 9001:9001 >/dev/null &
if kubectl -n monitoring get svc monitoring-grafana >/dev/null 2>&1; then
  echo "Grafana     http://localhost:3000   admin / $(sec monitoring grafana-creds admin-password)"
  kubectl -n monitoring port-forward svc/monitoring-grafana 3000:80 >/dev/null &
  echo "Prometheus  http://localhost:9090"
  kubectl -n monitoring port-forward svc/monitoring-prometheus 9090:9090 >/dev/null &
fi
wait
