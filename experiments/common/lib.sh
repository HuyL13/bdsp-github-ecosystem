# Shared by the experiment scripts.
NS=bdsp
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
JOB="${JOB:-$ROOT/experiments/common/benchmark_job.py}"
# total wall time of a SparkApplication in seconds (submission -> termination), includes executor start-up
app_seconds() {
  local s e
  s=$(kubectl -n $NS get sparkapplication "$1" -o jsonpath='{.status.lastSubmissionAttemptTime}')
  e=$(kubectl -n $NS get sparkapplication "$1" -o jsonpath='{.status.terminationTime}')
  echo $(( $(date -d "$e" +%s) - $(date -d "$s" +%s) ))
}
app_state() { kubectl -n $NS get sparkapplication "$1" -o jsonpath='{.status.applicationState.state}' 2>/dev/null; }
