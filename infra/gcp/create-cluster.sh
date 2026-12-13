#!/usr/bin/env bash
# Create the GKE experiment cluster: pool "storage" (MinIO, Postgres, downloader) + pool "compute" (Spark, Trino, Superset).
#   GCP_PROJECT=<id> DRY_RUN=1 bash infra/gcp/create-cluster.sh        # preview
#   GCP_PROJECT=<id> bash infra/gcp/create-cluster.sh --yes             # create (costs trial credit)
# Env: GCP_ZONE (us-central1-a) MACHINE_TYPE (e2-standard-2) STORAGE_NODES (1) COMPUTE_NODES (3) BOOT_DISK_GB (50)
# Total vCPU must stay <= 8 for the free trial: (STORAGE_NODES + COMPUTE_NODES) x 2 for e2-standard-2.
set -euo pipefail
# shellcheck source=_gcp.sh
source "$(dirname "${BASH_SOURCE[0]}")/_gcp.sh"
need_gcloud
confirm "$@"

total=$(( STORAGE_NODES + COMPUTE_NODES ))
echo "Cluster $CLUSTER_NAME in $GCP_PROJECT/$GCP_ZONE: $STORAGE_NODES storage + $COMPUTE_NODES compute x $MACHINE_TYPE ($total nodes)."
echo "Rough cost while running: $total x ~\$0.067/h (e2-standard-2, estimate); stop it with infra/gcp/stop.sh when idle."
if [[ "$MACHINE_TYPE" == e2-standard-2 ]] && (( total * 2 > 8 )); then
  echo "WARNING: $total nodes x 2 vCPU = $(( total * 2 )) vCPU > 8 (free-trial concurrent limit)." >&2
fi

# `clusters create` always makes a pool called default-pool (it has no flag to name it). Order tested on GKE by Hiếu
# (09/12/2026) keeps the vCPU peak <= 8: default-pool 1 node -> + storage -> delete default-pool -> + compute.
log "Cluster with a temporary default-pool (1 node)"
# Standard (not Autopilot): we need fixed node counts and node labels for the scale-out experiment.
run gcloud container clusters create "$CLUSTER_NAME" --project "$GCP_PROJECT" --zone "$GCP_ZONE" \
  --num-nodes 1 --machine-type "$MACHINE_TYPE" --disk-type pd-balanced --disk-size "$BOOT_DISK_GB" \
  --release-channel regular --logging=SYSTEM --monitoring=SYSTEM

log "Pool 'storage'"
run gcloud container node-pools create storage --cluster "$CLUSTER_NAME" --project "$GCP_PROJECT" --zone "$GCP_ZONE" \
  --num-nodes "$STORAGE_NODES" --machine-type "$MACHINE_TYPE" \
  --disk-type pd-balanced --disk-size "$BOOT_DISK_GB" --node-labels bdsp/role=storage

log "Remove default-pool (frees its vCPU before the compute pool)"
run gcloud container node-pools delete default-pool --cluster "$CLUSTER_NAME" --project "$GCP_PROJECT" \
  --zone "$GCP_ZONE" --quiet

log "Pool 'compute' (manual size; no autoscaler so experiments are repeatable)"
run gcloud container node-pools create compute --cluster "$CLUSTER_NAME" --project "$GCP_PROJECT" --zone "$GCP_ZONE" \
  --num-nodes "$COMPUTE_NODES" --machine-type "$MACHINE_TYPE" \
  --disk-type pd-balanced --disk-size "$BOOT_DISK_GB" --node-labels bdsp/role=compute

get_credentials
if [[ "${DRY_RUN:-0}" != "1" ]]; then kubectl get nodes -L bdsp/role; fi
echo
echo "Next (see infra/cluster/gke.md):"
echo "  bash infra/gcp/setup-registry.sh                       # Artifact Registry repo"
echo "  export REGISTRY=$GCP_REGION-docker.pkg.dev/$GCP_PROJECT/$AR_REPO BUILD_WITH=cloudbuild USE_EXISTING_CLUSTER=1 MINIO_SIZE=250Gi"
echo "  bash infra/scripts/deploy.sh && bash infra/scripts/check-g1.sh && bash infra/scripts/check-g2.sh"
