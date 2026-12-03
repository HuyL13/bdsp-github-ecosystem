#!/usr/bin/env bash
# Run AFTER deploy.sh succeeds. UTC [start, end); stop at the first failed step.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
source infra/scripts/_env.sh
[[ $# == 2 ]] || { echo 'Usage: bash experiments/hoang-one-day/run.sh START_DATE END_DATE (exclusive)' >&2; exit 2; }
START_DATE=$1; END_DATE=$2
# Validate before any cluster operation, download or output-file creation.
bash sql/hoang/render.sh sql/hoang/00_reconcile.sql "$START_DATE" "$END_DATE" >/dev/null
LAST_DATE=$(date -u -d "$END_DATE -1 day" +%F)
WORKERS=${WORKERS:-4}
[[ "$WORKERS" =~ ^[1-9][0-9]*$ ]] || { echo 'WORKERS must be positive'; exit 2; }
OUT="${OUT:-$ROOT/experiments/hoang-one-day/results/$(date +%Y%m%d-%H%M%S)}"
mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd)"
[[ ! -e "$OUT/steps.csv" ]] || { echo 'Refusing to overwrite an existing run'; exit 2; }
printf '{"format_version":2,"start":"%s","end":"%s","benchmark_submissions":3}\n' "$START_DATE" "$END_DATE" > "$OUT/run-config.json"
printf 'step,start_utc,seconds,exit_code\n' > "$OUT/steps.csv"
step() {
  local name=$1 started=$SECONDS stamp rc
  shift
  stamp=$(date -u +%FT%TZ)
  echo "==> $name"
  if timeout 1800 "$@" > "$OUT/$name.log" 2>&1; then rc=0; else rc=$?; fi
  printf '%s,%s,%s,%s\n' "$name" "$stamp" "$((SECONDS-started))" "$rc" >> "$OUT/steps.csv"
  tail -25 "$OUT/$name.log"
  if (( rc != 0 )); then
    kubectl -n bdsp get pods -o wide > "$OUT/pods-failed.txt" 2>&1 || true
    kubectl -n bdsp get events --sort-by=.metadata.creationTimestamp > "$OUT/events-failed.txt" 2>&1 || true
    echo "STOP: $name failed. See $OUT/$name.log" >&2
    exit "$rc"
  fi
}
[[ "$(kubectl config current-context)" == kind-bdsp ]] || { echo 'Expected kind-bdsp context'; exit 1; }
step g1 bash infra/scripts/check-g1.sh
step g2 bash infra/scripts/check-g2.sh
if kubectl -n bdsp get deployment superset >/dev/null 2>&1; then
  step serving-stop bash infra/scripts/serving.sh stop
fi
step download bash ingestion/run-download.sh "$START_DATE" "$LAST_DATE" "$WORKERS"
kubectl -n bdsp logs "job/download-$START_DATE-$LAST_DATE" > "$OUT/download-driver.log"
step parse bash infra/scripts/submit-job.sh spark-jobs/curate/parse_events.py -- --start "$START_DATE" --end "$LAST_DATE"
kubectl -n bdsp logs parse-events-driver > "$OUT/parse-driver.log"
step quality bash infra/scripts/submit-job.sh spark-jobs/curate/data_quality.py
kubectl -n bdsp logs data-quality-driver > "$OUT/quality-driver.log"
# Separate SparkApplications; each has exactly one measured iteration.
for run in 1 2 3; do
  step "benchmark-$run" bash infra/scripts/submit-job.sh spark-jobs/analytics/repo_monthly_benchmark.py --name "repo-monthly-benchmark-$run" -- --iterations 1 --start "$START_DATE" --end "$END_DATE"
  kubectl -n bdsp logs "repo-monthly-benchmark-$run-driver" > "$OUT/benchmark-$run-driver.log"
done
step serving-deploy bash infra/scripts/deploy-serving.sh
step g4 bash infra/scripts/check-g4.sh
step g5 bash infra/scripts/check-g5.sh
step reconcile bash infra/scripts/trino-sql.sh "$(bash sql/hoang/render.sh sql/hoang/00_reconcile.sql "$START_DATE" "$END_DATE")"
grep -qw true "$OUT/reconcile.log" || { echo 'STOP: duplicate IDs in selected cohort'; exit 1; }
for query in sql/hoang/0[1-5]_*.sql; do
  step "$(basename "$query" .sql)" bash infra/scripts/trino-sql.sh "$(bash sql/hoang/render.sh "$query" "$START_DATE" "$END_DATE")"
done
echo "RANGE_QUERIES_OK: $OUT (run verify-results.ps1 against an independent reference)"
