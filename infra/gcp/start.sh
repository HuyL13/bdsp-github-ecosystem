#!/usr/bin/env bash
# Start of a work session: bring the node pools back and restart MinIO and Postgres (data is still on the PVC).
#   GCP_PROJECT=<id> bash infra/gcp/start.sh --yes
# Trino/Superset stay off (they use RAM the benchmarks need): bash infra/scripts/serving.sh start
set -euo pipefail
# shellcheck source=_gcp.sh
source "$(dirname "${BASH_SOURCE[0]}")/_gcp.sh"
need_gcloud
confirm "$@"

log "Scaling node pools up ($STORAGE_NODES storage, $COMPUTE_NODES compute)"
# compute first: otherwise kube-dns, metrics-server and spark-operator all land on the storage node
# (~973m of 1930m CPU, measured by Hiếu 09/12) and a driver pinned there (--driver-node storage, 1 core) stays Pending.
resize_pool compute "$COMPUTE_NODES"
resize_pool storage "$STORAGE_NODES"
get_credentials
if [[ "${DRY_RUN:-0}" != "1" ]]; then
  want=$(( STORAGE_NODES + COMPUTE_NODES ))
  until [[ "$(kubectl get nodes --no-headers 2>/dev/null | grep -c ' Ready')" -ge "$want" ]]; do sleep 10; done
  kubectl get nodes -L bdsp/role
  kubectl -n bdsp scale statefulset/minio statefulset/postgres --replicas=1
  kubectl -n bdsp rollout status statefulset/minio --timeout=600s
  kubectl -n bdsp rollout status statefulset/postgres --timeout=600s
  echo "Ready. Check: bash infra/scripts/check-g1.sh"
fi
