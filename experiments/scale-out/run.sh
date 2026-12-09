#!/usr/bin/env bash
# Scale-out experiment: the same job with different executor counts, REPEATS runs each.
#   bash experiments/scale-out/run.sh                              # laptop default: 1 and 2 executors x 3
#   EXECUTORS="1 2 4" REPEATS=3 bash experiments/scale-out/run.sh  # experiment cluster
# Env: JOB=path/to/job.py (must print `BENCH {json}` lines), EXEC_CORES, EXEC_MEM, ITERATIONS
# GKE: NODE_SCALING=1 resizes the compute pool to N nodes for N executors (physical scale-out, needs GCP_PROJECT);
#      DRIVER_NODE=storage pins the driver to the storage node; EXEC_REQUEST_CORES=0.7 sets the executor pod CPU request.
set -euo pipefail
# shellcheck source=../common/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/../common/lib.sh"
EXECUTORS="${EXECUTORS:-1 2}"; REPEATS="${REPEATS:-3}"; EXEC_CORES="${EXEC_CORES:-1}"
EXEC_MEM="${EXEC_MEM:-2g}"; ITERATIONS="${ITERATIONS:-1}"
OUT="$ROOT/experiments/scale-out/results/$(date +%Y%m%d-%H%M%S)"; mkdir -p "$OUT"
kubectl get nodes -o wide > "$OUT/nodes.txt"
echo "executors,exec_cores,exec_mem,run,iteration,query_seconds,app_seconds,input_rows,rows_per_sec,result_rows,checksum" > "$OUT/results.csv"
for n in $EXECUTORS; do
  if [[ "${NODE_SCALING:-0}" == 1 ]]; then echo "### compute pool -> $n node(s)"; set_compute_nodes "$n"; kubectl get nodes -o wide > "$OUT/nodes-n$n.txt"; fi
  for r in $(seq 1 "$REPEATS"); do
    app="bench-n$n-r$r"
    echo "### executors=$n run=$r"
    bash "$ROOT/infra/scripts/submit-job.sh" "$JOB" --name "$app" --executors "$n" \
      --executor-cores "$EXEC_CORES" --executor-memory "$EXEC_MEM" $(submit_extra_args) -- --iterations "$ITERATIONS" > "$OUT/$app.submit.log" 2>&1 \
      || { echo "run failed, see $OUT/$app.submit.log"; exit 1; }
    kubectl -n $NS logs "$app-driver" > "$OUT/$app.driver.log"
    secs=$(app_seconds "$app")
    grep '^BENCH {' "$OUT/$app.driver.log" | sed 's/^BENCH //' | python -I -c "
import sys, json
for l in sys.stdin:
    m = json.loads(l)
    print($n, $EXEC_CORES, '$EXEC_MEM', $r, m['iteration'], m['seconds'], $secs, m['input_rows'], m['rows_per_sec'], m['result_rows'], m['checksum'], sep=',')
" | tr -d '\r' | tee -a "$OUT/results.csv"
    kubectl -n $NS delete sparkapplication "$app" >/dev/null
  done
done
python -I "$ROOT/experiments/scale-out/summarize.py" "$OUT/results.csv" | tr -d '\r' | tee "$OUT/summary.md"
echo "Results in $OUT"
