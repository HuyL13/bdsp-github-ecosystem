#!/usr/bin/env bash
# Mock external jobs to verify orchestration without downloading data or starting Spark.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
tmp=$(mktemp -d)
mkdir "$tmp/bin" "$tmp/out"
trap 'rm -f "$tmp/bin/bash" "$tmp/bin/kubectl" "$tmp/calls.log" "$tmp/out/"*; rmdir "$tmp/bin" "$tmp/out" "$tmp"' EXIT
export REAL_BASH=$BASH CALLS="$tmp/calls.log"
cat > "$tmp/bin/bash" <<'EOF'
#!/usr/bin/env bash
case "$1" in
  infra/scripts/*|ingestion/run-download.sh)
    printf '%s\n' "$*" >> "$CALLS"
    if [[ "$1" == infra/scripts/trino-sql.sh ]]; then echo true; fi
    ;;
  *) exec "$REAL_BASH" "$@";;
esac
EOF
# Use the actual interpreter in shebangs, avoiding recursive PATH lookup of the mock.
sed -i "1c#!$BASH" "$tmp/bin/bash"
cat > "$tmp/bin/kubectl" <<EOF
#!$BASH
if [[ "\$*" == 'config current-context' ]]; then echo kind-bdsp
elif [[ "\$*" == *'get deployment'* ]]; then exit 1
fi
EOF
chmod +x "$tmp/bin/bash" "$tmp/bin/kubectl"
export PATH="$tmp/bin:$PATH"
OUT="$tmp/out" "$REAL_BASH" experiments/hoang-one-day/run.sh 2024-01-31 2024-02-02 >/dev/null
grep -q '^ingestion/run-download.sh 2024-01-31 2024-02-01 4$' "$CALLS"
grep -q '^infra/scripts/submit-job.sh spark-jobs/curate/parse_events.py -- --start 2024-01-31 --end 2024-02-01$' "$CALLS"
[[ $(grep -c 'repo_monthly_benchmark.py --name repo-monthly-benchmark-[123] -- --iterations 1 --start 2024-01-31 --end 2024-02-02' "$CALLS") == 3 ]]
[[ $(wc -l < "$tmp/out/steps.csv") == 18 ]]
! grep -q '{{\|2024-01-10\|5048176' "$CALLS"
echo 'PASS: multi-month dates, inclusive ingestion end, 3 separate submissions, 17 steps'
for range in '2024-02-30 2024-03-02' '2024-02-02 2024-02-02' "2024-01-31 2024-02-01\';DROP"; do
  read -r start end <<< "$range"
  if "$REAL_BASH" sql/hoang/render.sh sql/hoang/00_reconcile.sql "$start" "$end" >/dev/null 2>&1; then
    echo "FAIL: accepted invalid range $range"; exit 1
  fi
done
echo 'PASS: rejects invalid, empty and unsafe date ranges'
echo 'RUNNER_CONTRACT_TESTS_PASS (external jobs mocked)'
