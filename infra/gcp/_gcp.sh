# Sourced by infra/gcp/*.sh. Shared settings and helpers for the GKE experiment cluster.
# Nothing here creates resources by itself. Scripts that cost money print what they will do first;
# set DRY_RUN=1 to only print the gcloud commands.
set -euo pipefail

: "${GCP_PROJECT:?set GCP_PROJECT (project id of the account that owns the trial credit)}"
GCP_ZONE="${GCP_ZONE:-us-central1-a}"
GCP_REGION="${GCP_ZONE%-*}"
CLUSTER_NAME="${CLUSTER_NAME:-bdsp}"
MACHINE_TYPE="${MACHINE_TYPE:-e2-standard-2}"
STORAGE_NODES="${STORAGE_NODES:-1}"
COMPUTE_NODES="${COMPUTE_NODES:-3}"
BOOT_DISK_GB="${BOOT_DISK_GB:-50}"
AR_REPO="${AR_REPO:-bdsp}"

log() { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }

# run <cmd...>: print the command, execute it unless DRY_RUN=1.
run() {
  printf '+ %s\n' "$*"
  if [[ "${DRY_RUN:-0}" != "1" ]]; then "$@"; fi
}

need_gcloud() {
  if [[ "${DRY_RUN:-0}" == "1" ]]; then return 0; fi
  command -v gcloud >/dev/null 2>&1 || { echo "MISSING: gcloud (winget install Google.CloudSDK), then gcloud auth login" >&2; exit 1; }
}

# confirm: costs money -> require --yes (or CONFIRM=1) unless DRY_RUN=1.
confirm() {
  if [[ "${DRY_RUN:-0}" == "1" || "${CONFIRM:-0}" == "1" ]]; then return 0; fi
  for a in "$@"; do [[ "$a" == "--yes" ]] && return 0; done
  echo "This changes billable resources in project $GCP_PROJECT. Re-run with --yes (or DRY_RUN=1 to preview)." >&2
  exit 2
}

resize_pool() {  # <pool> <n>
  run gcloud container clusters resize "$CLUSTER_NAME" --node-pool "$1" --num-nodes "$2" \
    --zone "$GCP_ZONE" --project "$GCP_PROJECT" --quiet
}

get_credentials() {
  run gcloud container clusters get-credentials "$CLUSTER_NAME" --zone "$GCP_ZONE" --project "$GCP_PROJECT"
}
