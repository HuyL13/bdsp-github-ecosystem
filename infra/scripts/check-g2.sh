#!/usr/bin/env bash
# Gate G2 check: submit the smoke SparkApplication and wait for it to finish.
# Proves: Spark driver+executors run as pods, S3A read/write to MinIO, Iceberg JDBC catalog in Postgres.
set -euo pipefail
NS=bdsp
APP=g2-smoke-iceberg
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# shellcheck source=_env.sh
source "$ROOT/infra/scripts/_env.sh"

kubectl -n "$NS" delete sparkapplication "$APP" --ignore-not-found >/dev/null
apply_images < "$ROOT/infra/spark/apps/smoke-iceberg.yaml" | kubectl apply -f -

echo "Waiting for $APP ..."
for _ in $(seq 1 120); do
  state=$(kubectl -n "$NS" get sparkapplication "$APP" -o jsonpath='{.status.applicationState.state}' 2>/dev/null || true)
  [[ "$state" == "COMPLETED" || "$state" == "FAILED" || "$state" == "SUBMISSION_FAILED" ]] && break
  sleep 5
done
echo "State: ${state:-unknown}"
echo
echo "== Executor pods seen during the run"
kubectl -n "$NS" get sparkapplication "$APP" -o jsonpath='{range .status.executorState}{@}{"\n"}{end}' || true
echo
echo "== Driver log (filtered)"
kubectl -n "$NS" logs "$APP-driver" 2>/dev/null | grep -vE '^\s*$|WARN|INFO' | tail -60
echo
[[ "$state" == "COMPLETED" ]] && kubectl -n "$NS" logs "$APP-driver" | grep -q "G2 SMOKE TEST: PASS" \
  && echo "G2 CHECK: PASS" || { echo "G2 CHECK: FAIL"; exit 1; }
