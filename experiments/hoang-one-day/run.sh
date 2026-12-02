#!/usr/bin/env bash
# Run AFTER deploy.sh succeeds. One day on kind; stop at the first failed step.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
source infra/scripts/_env.sh
OUT="${OUT:-$ROOT/experiments/hoang-one-day/results/$(date +%Y%m%d-%H%M%S)}"
mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd)"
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
step download bash ingestion/run-download.sh 2024-01-10 2024-01-10 8
kubectl -n bdsp logs job/download-2024-01-10-2024-01-10 > "$OUT/download-driver.log"
step parse bash infra/scripts/submit-job.sh spark-jobs/curate/parse_events.py -- --date 2024-01-10
kubectl -n bdsp logs parse-events-driver > "$OUT/parse-driver.log"
step quality bash infra/scripts/submit-job.sh spark-jobs/curate/data_quality.py
kubectl -n bdsp logs data-quality-driver > "$OUT/quality-driver.log"
step benchmark bash infra/scripts/submit-job.sh spark-jobs/analytics/repo_monthly_benchmark.py -- --iterations 3 --start 2024-01-10 --end 2024-01-11
kubectl -n bdsp logs repo-monthly-benchmark-driver > "$OUT/benchmark-driver.log"
step serving-deploy bash infra/scripts/deploy-serving.sh
step g4 bash infra/scripts/check-g4.sh
step g5 bash infra/scripts/check-g5.sh
step reconcile bash infra/scripts/trino-sql.sh "SELECT count(*) = 5048176 AND count(DISTINCT id) = 5048176 AND count(DISTINCT date_trunc('hour', created_at)) = 24 AS sample_validated, count(*) AS events, count(DISTINCT repo_id) AS repos, count(DISTINCT actor_id) AS actors FROM lake.curated.events WHERE created_at >= TIMESTAMP '2024-01-10 00:00:00' AND created_at < TIMESTAMP '2024-01-11 00:00:00'"
grep -qw true "$OUT/reconcile.log" || { echo 'STOP: sample differs from G3 reference'; exit 1; }
for query in sql/hoang/*.sql; do
  step "$(basename "$query" .sql)" bash infra/scripts/trino-sql.sh "$(cat "$query")"
done
echo "ONE_DAY_QUERIES_OK: $OUT"
