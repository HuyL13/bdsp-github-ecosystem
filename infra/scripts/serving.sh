#!/usr/bin/env bash
# Stop/start Trino and Superset to free RAM (laptop) or to keep benchmarks clean.
#   bash infra/scripts/serving.sh stop|start
set -euo pipefail
case "${1:-}" in
  stop) r=0;;
  start) r=1;;
  *) echo "usage: $0 stop|start"; exit 1;;
esac
kubectl -n bdsp scale deploy/trino-coordinator deploy/trino-worker deploy/superset --replicas=$r
