#!/usr/bin/env bash
# Fault injection: run the job once cleanly, run it again and force-delete one executor pod KILL_AFTER seconds
# after the first iteration finished, then compare runtime and result checksum.
#   KILL_AFTER=10 EXECUTORS=2 ITERATIONS=4 bash experiments/fault-tolerance/run.sh
# GKE: KILL_MODE=node deletes the whole VM that hosts the victim executor (needs GCP_PROJECT and the Compute Instance
#      Admin role); the node pool recreates it. DRIVER_NODE=storage keeps the driver off the killed node.
set -euo pipefail
# shellcheck source=../common/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/../common/lib.sh"
EXECUTORS="${EXECUTORS:-2}"; EXEC_MEM="${EXEC_MEM:-2g}"; ITERATIONS="${ITERATIONS:-4}"; KILL_AFTER="${KILL_AFTER:-10}"
OUT="$ROOT/experiments/fault-tolerance/results/$(date +%Y%m%d-%H%M%S)"; mkdir -p "$OUT"
submit() {
  local name=$1; shift
  bash "$ROOT/infra/scripts/submit-job.sh" "$JOB" --name "$name" --executors "$EXECUTORS" --executor-memory "$EXEC_MEM" $(submit_extra_args) "$@" -- --iterations "$ITERATIONS"
}

echo "### baseline"
submit fault-baseline > "$OUT/baseline.submit.log" 2>&1 || { echo "baseline failed, see $OUT/baseline.submit.log"; exit 1; }
kubectl -n $NS logs fault-baseline-driver > "$OUT/baseline.driver.log"
base_secs=$(app_seconds fault-baseline)

echo "### run with failure"
submit fault-kill --no-wait > "$OUT/kill.submit.log" 2>&1
until kubectl -n $NS logs fault-kill-driver 2>/dev/null | grep -q '^BENCH {'; do
  s=$(app_state fault-kill) || true
  [[ "$s" == FAILED || "$s" == COMPLETED ]] && { echo "job ended before the kill ($s)"; exit 1; }
  sleep 2
done
sleep "$KILL_AFTER"
[[ "$(app_state fault-kill)" == RUNNING ]] || { echo "job ended before the kill; raise ITERATIONS or lower KILL_AFTER"; exit 1; }
kubectl -n $NS get pod -l job=fault-kill -o wide > "$OUT/pods-before.txt"
drv_node=$(kubectl -n $NS get pod fault-kill-driver -o jsonpath='{.spec.nodeName}')
victim=""; vnode=""
while read -r pod node; do
  if [[ "${KILL_MODE:-pod}" != node || "$node" != "$drv_node" ]]; then victim=$pod; vnode=$node; break; fi
done < <(kubectl -n $NS get pod -l job=fault-kill,spark-role=executor --field-selector=status.phase=Running \
           -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.spec.nodeName}{"\n"}{end}')
[[ -n "$victim" ]] || { echo "no executor to kill (in node mode every executor shares the driver's node; use DRIVER_NODE=storage)"; exit 1; }
nodes_before=$(kubectl get nodes --no-headers | wc -l)
if [[ "${KILL_MODE:-pod}" == node ]]; then
  : "${GCP_PROJECT:?set GCP_PROJECT for KILL_MODE=node}"
  echo "$(date -u +%FT%TZ) deleting VM $vnode (hosts executor $victim)" | tee "$OUT/kill.txt"
  gcloud compute instances delete "$vnode" --zone "${GCP_ZONE:-us-central1-a}" --project "$GCP_PROJECT" --quiet
else
  echo "$(date -u +%FT%TZ) force-deleted $victim" | tee "$OUT/kill.txt"
  kubectl -n $NS delete pod "$victim" --grace-period=0 --force >/dev/null 2>&1
fi
sleep 15; kubectl -n $NS get pod -l job=fault-kill -o wide > "$OUT/pods-after.txt"
while s=$(app_state fault-kill); [[ "$s" != COMPLETED && "$s" != FAILED ]]; do sleep 5; done
kubectl -n $NS logs fault-kill-driver > "$OUT/kill.driver.log"
kill_secs=$(app_seconds fault-kill)
grep -E 'Lost executor|Lost task|FetchFailed|Resubmitting|ExecutorPodsAllocator' "$OUT/kill.driver.log" > "$OUT/recovery-events.log" || true

{
  python -I "$ROOT/experiments/fault-tolerance/compare.py" "$OUT/baseline.driver.log" "$OUT/kill.driver.log" "$base_secs" "$kill_secs" "$s" | tr -d '\r'
  echo "Killed: $(cat "$OUT/kill.txt")"
  echo "Recovery log lines (recovery-events.log): $(wc -l < "$OUT/recovery-events.log")"
} | tee "$OUT/summary.md"
if [[ "${KILL_MODE:-pod}" == node ]]; then
  t0=$(date +%s)
  until [[ "$(kubectl get nodes --no-headers 2>/dev/null | grep -c ' Ready')" -ge "$nodes_before" ]]; do sleep 10; done
  echo "node back to Ready after $(( $(date +%s) - t0 ))s (measured after the job ended; GKE recreates the VM)" | tee "$OUT/node-recovery.txt"
fi
kubectl -n $NS delete sparkapplication fault-baseline fault-kill >/dev/null
echo "Results in $OUT"
