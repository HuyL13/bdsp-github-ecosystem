#!/usr/bin/env bash
# End of a work session: stop MinIO/Postgres cleanly, then scale BOTH node pools to 0 (VMs stop billing).
# The PVC (persistent disk with the data) stays and keeps costing ~$0.8/day for 250 GB. Resume with start.sh.
#   GCP_PROJECT=<id> bash infra/gcp/stop.sh --yes
set -euo pipefail
# shellcheck source=_gcp.sh
source "$(dirname "${BASH_SOURCE[0]}")/_gcp.sh"
need_gcloud
confirm "$@"

if [[ "${DRY_RUN:-0}" != "1" ]]; then
  log "Stopping workloads cleanly (data stays on the PVC)"
  kubectl -n bdsp scale deploy/trino-coordinator deploy/trino-worker deploy/superset --replicas=0 2>/dev/null || true
  kubectl -n bdsp delete sparkapplication --all --ignore-not-found >/dev/null 2>&1 || true
  kubectl -n bdsp scale statefulset/minio statefulset/postgres --replicas=0
  kubectl -n bdsp wait --for=delete pod/minio-0 pod/postgres-0 --timeout=120s || true
fi
log "Scaling node pools to 0"
resize_pool compute 0
resize_pool storage 0
echo "Stopped. Log it in docs/infra/gcp-log.md."
