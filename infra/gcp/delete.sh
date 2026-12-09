#!/usr/bin/env bash
# DESTRUCTIVE: delete the whole GKE cluster, including the PVC with all MinIO data and the Iceberg catalog.
# Only after every result (logs, CSV, screenshots, billing numbers) is committed to the repo.
#   GCP_PROJECT=<id> bash infra/gcp/delete.sh --i-have-saved-results <cluster-name>
set -euo pipefail
# shellcheck source=_gcp.sh
source "$(dirname "${BASH_SOURCE[0]}")/_gcp.sh"
need_gcloud
if [[ "${DRY_RUN:-0}" != "1" ]]; then
  if [[ "${1:-}" != "--i-have-saved-results" || "${2:-}" != "$CLUSTER_NAME" ]]; then
    echo "Refusing: pass --i-have-saved-results $CLUSTER_NAME to confirm. This deletes all data on the cluster." >&2
    exit 2
  fi
fi
run gcloud container clusters delete "$CLUSTER_NAME" --zone "$GCP_ZONE" --project "$GCP_PROJECT" --quiet
echo "Also remove leftover disks (gcloud compute disks list) and the Artifact Registry repo '$AR_REPO' if no longer needed."
