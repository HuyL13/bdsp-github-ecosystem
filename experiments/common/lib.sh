# Shared by the experiment scripts.
NS=bdsp
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
JOB="${JOB:-$ROOT/experiments/common/benchmark_job.py}"
# total wall time of a SparkApplication in seconds (submission -> termination), includes executor start-up
app_seconds() {
  local s e
  s=$(kubectl -n $NS get sparkapplication "$1" -o jsonpath='{.status.lastSubmissionAttemptTime}')
  e=$(kubectl -n $NS get sparkapplication "$1" -o jsonpath='{.status.terminationTime}')
  python3 -c 'import sys; from datetime import datetime
p = lambda x: datetime.fromisoformat(x.replace("Z", "+00:00"))
print(int((p(sys.argv[2]) - p(sys.argv[1])).total_seconds()))' "$s" "$e"
}
app_state() { kubectl -n $NS get sparkapplication "$1" -o jsonpath='{.status.applicationState.state}' 2>/dev/null; }

# --- GKE helpers (optional) ----------------------------------------------------------------------------------
# DRIVER_NODE=storage  -> pin the Spark driver to the storage node so it does not take a compute slot.
# EXEC_REQUEST_CORES=0.7 -> CPU request per executor pod (to fit 2 executors on a 2-vCPU node).
submit_extra_args() {
  [[ -n "${DRIVER_NODE:-}" ]] && printf -- '--driver-node\n%s\n' "$DRIVER_NODE"
  [[ -n "${EXEC_REQUEST_CORES:-}" ]] && printf -- '--executor-request-cores\n%s\n' "$EXEC_REQUEST_CORES"
  return 0
}
# set_compute_nodes N: resize the GKE "compute" pool to N nodes and wait until the cluster has N compute nodes Ready.
# Needs GCP_PROJECT (+ GCP_ZONE, CLUSTER_NAME) and the Kubernetes Engine Admin role.
set_compute_nodes() {
  local n=$1
  : "${GCP_PROJECT:?set GCP_PROJECT to resize the compute pool}"
  gcloud container clusters resize "${CLUSTER_NAME:-bdsp}" --node-pool compute --num-nodes "$n" \
    --zone "${GCP_ZONE:-us-central1-a}" --project "$GCP_PROJECT" --quiet
  until [[ "$(kubectl get nodes -l bdsp/role=compute --no-headers 2>/dev/null | grep -c ' Ready')" == "$n" ]]; do sleep 10; done
}
