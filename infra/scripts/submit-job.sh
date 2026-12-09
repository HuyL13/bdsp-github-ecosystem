#!/usr/bin/env bash
# Submit a PySpark job to the cluster WITHOUT rebuilding the image.
# The job's folder (*.py files) is shipped as a ConfigMap and mounted at /opt/bdsp/app,
# so editing code -> resubmitting takes seconds. Rebuild the image only when adding jars/Python packages.
#
# Usage:
#   bash infra/scripts/submit-job.sh <path/to/job.py> [options] [-- job args...]
# Options:
#   --name NAME            SparkApplication name (default: file name, e.g. parse-events)
#   --executors N          executor instances (default 2)
#   --executor-cores N     cores per executor (default 1)
#   --executor-memory M    memory per executor (default 2g)
#   --driver-memory M      driver memory (default 1g)
#   --driver-node ROLE     pin the driver to nodes labelled bdsp/role=ROLE (e.g. storage: takes no compute slot)
#   --executor-request-cores X   CPU request per executor pod (e.g. 0.7 to fit 2 executors on a 2-vCPU node)
#   --no-wait              submit and return immediately
#   --dry-run              print the generated SparkApplication and exit
# Examples:
#   bash infra/scripts/submit-job.sh spark-jobs/curate/parse_events.py -- --date 2024-01-01
#   bash infra/scripts/submit-job.sh spark-jobs/curate/parse_events.py --executors 4 --executor-memory 3g
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# shellcheck source=_env.sh
source "$ROOT/infra/scripts/_env.sh"

NS=bdsp
IMAGE="$SPARK_IMAGE"   # resolved in _env.sh (REGISTRY / SPARK_IMAGE)
[[ $# -ge 1 ]] || { sed -n '2,20p' "$0"; exit 1; }
JOB="$1"; shift
[[ -f "$JOB" ]] || { echo "Job file not found: $JOB" >&2; exit 1; }

NAME="$(basename "$JOB" .py | tr '_' '-' | tr '[:upper:]' '[:lower:]')"
EXECUTORS=2; EXEC_CORES=1; EXEC_MEM=2g; DRIVER_MEM=1g; DRIVER_NODE=""; REQ_CORES=""; WAIT=1; DRY=0; ARGS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --name) NAME="$2"; shift 2;;
    --executors) EXECUTORS="$2"; shift 2;;
    --executor-cores) EXEC_CORES="$2"; shift 2;;
    --executor-memory) EXEC_MEM="$2"; shift 2;;
    --driver-memory) DRIVER_MEM="$2"; shift 2;;
    --driver-node) DRIVER_NODE="$2"; shift 2;;
    --executor-request-cores) REQ_CORES="$2"; shift 2;;
    --no-wait) WAIT=0; shift;;
    --dry-run) DRY=1; shift;;
    --) shift; ARGS=("$@"); break;;
    *) echo "Unknown option $1" >&2; exit 1;;
  esac
done

JOB_DIR="$(dirname "$JOB")"
MAIN="$(basename "$JOB")"
CM="job-$NAME"

args_yaml=""
if [[ ${#ARGS[@]} -gt 0 ]]; then
  args_yaml="  arguments:"
  for a in "${ARGS[@]}"; do args_yaml+=$'\n'"    - \"${a//\"/\\\"}\""; done
fi

extra_conf=""
if [[ -n "$DRIVER_NODE" ]]; then
  extra_conf+=$'\n'"    spark.kubernetes.driver.node.selector.bdsp/role: $DRIVER_NODE"
fi
if [[ -n "$REQ_CORES" ]]; then
  extra_conf+=$'\n'"    spark.kubernetes.executor.request.cores: \"$REQ_CORES\""
fi

secret_conf() {
  local role=$1
  cat <<EOF
    spark.kubernetes.$role.secretKeyRef.AWS_ACCESS_KEY_ID: minio-creds:root-user
    spark.kubernetes.$role.secretKeyRef.AWS_SECRET_ACCESS_KEY: minio-creds:root-password
    spark.kubernetes.$role.secretKeyRef.ICEBERG_JDBC_USER: postgres-creds:user
    spark.kubernetes.$role.secretKeyRef.ICEBERG_JDBC_PASSWORD: postgres-creds:password
EOF
}

APP_YAML=$(cat <<EOF
apiVersion: sparkoperator.k8s.io/v1beta2
kind: SparkApplication
metadata:
  name: $NAME
  namespace: $NS
spec:
  type: Python
  pythonVersion: "3"
  mode: cluster
  image: $IMAGE
  imagePullPolicy: IfNotPresent
  mainApplicationFile: local:///opt/bdsp/app/$MAIN
  sparkVersion: "3.5.7"
$args_yaml
  restartPolicy:
    type: Never
  volumes:
    - name: app
      configMap:
        name: $CM
  sparkConf:
$(secret_conf driver)
$(secret_conf executor)
    spark.kubernetes.node.selector.bdsp/role: compute$extra_conf
  driver:
    cores: 1
    memory: $DRIVER_MEM
    serviceAccount: spark
    labels: {app: spark, job: $NAME}
    volumeMounts:
      - {name: app, mountPath: /opt/bdsp/app}
  executor:
    instances: $EXECUTORS
    cores: $EXEC_CORES
    memory: $EXEC_MEM
    labels: {app: spark, job: $NAME}
    volumeMounts:
      - {name: app, mountPath: /opt/bdsp/app}
EOF
)

if [[ $DRY == 1 ]]; then echo "$APP_YAML"; exit 0; fi

echo "==> ConfigMap $CM from $JOB_DIR/*.py"
kubectl -n $NS create configmap "$CM" --from-file="$JOB_DIR" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
echo "==> SparkApplication $NAME (executors=$EXECUTORS x ${EXEC_CORES}c/${EXEC_MEM}, driver=${DRIVER_MEM})"
kubectl -n $NS delete sparkapplication "$NAME" --ignore-not-found --wait=true >/dev/null
echo "$APP_YAML" | kubectl apply -f - >/dev/null

if [[ $WAIT == 0 ]]; then
  echo "Submitted. Follow: kubectl -n $NS logs -f $NAME-driver"; exit 0
fi

echo "==> Waiting (Spark UI while running: kubectl -n $NS port-forward $NAME-driver 4040:4040)"
start=$(date +%s); state=""
while true; do
  state=$(kubectl -n $NS get sparkapplication "$NAME" -o jsonpath='{.status.applicationState.state}' 2>/dev/null || true)
  case "$state" in COMPLETED|FAILED|SUBMISSION_FAILED) break;; esac
  sleep 5
done
echo "==> State: $state  ($(( $(date +%s) - start ))s)"
echo "==> Driver log (stdout of your job + errors):"
kubectl -n $NS logs "$NAME-driver" 2>/dev/null | grep -vE ' (INFO|WARN) ' | tail -80 || \
  kubectl -n $NS get sparkapplication "$NAME" -o jsonpath='{.status.applicationState.errorMessage}'
[[ "$state" == "COMPLETED" ]]
