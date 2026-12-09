#!/usr/bin/env bash
# Enable the APIs and create the Artifact Registry Docker repo used for the project images.
#   GCP_PROJECT=<id> bash infra/gcp/setup-registry.sh [--mirror]
# --mirror also copies the Docker Hub images (MinIO, Postgres, python) into the repo with Cloud Build
# (runs in amd64 in the cloud, so it works from a Mac too). Only needed if nodes hit Docker Hub rate limits (HTTP 429);
# afterwards export MINIO_IMAGE / POSTGRES_IMAGE / PYTHON_IMAGE as printed.
# If a build fails with a permission error, grant the Cloud Build service account roles/artifactregistry.writer.
set -euo pipefail
# shellcheck source=_gcp.sh
source "$(dirname "${BASH_SOURCE[0]}")/_gcp.sh"
need_gcloud

log "APIs"
run gcloud services enable artifactregistry.googleapis.com cloudbuild.googleapis.com container.googleapis.com \
  compute.googleapis.com --project "$GCP_PROJECT"

log "Artifact Registry repo $AR_REPO in $GCP_REGION"
if [[ "${DRY_RUN:-0}" == "1" ]] || ! gcloud artifacts repositories describe "$AR_REPO" --location "$GCP_REGION" --project "$GCP_PROJECT" >/dev/null 2>&1; then
  run gcloud artifacts repositories create "$AR_REPO" --repository-format=docker --location "$GCP_REGION" \
    --project "$GCP_PROJECT" --description "BDSP images"
else
  echo "exists"
fi

REG="$GCP_REGION-docker.pkg.dev/$GCP_PROJECT/$AR_REPO"
if [[ "${1:-}" == "--mirror" ]]; then
  log "Mirror Docker Hub images into $REG"
  cfg="$(mktemp)"
  printf '%s\n' \
    'steps:' \
    '  - {name: gcr.io/cloud-builders/docker, args: ["pull", "bitnamilegacy/minio:2025.7.23"]}' \
    '  - {name: gcr.io/cloud-builders/docker, args: ["tag", "bitnamilegacy/minio:2025.7.23", "'"$REG"'/minio:2025.7.23"]}' \
    '  - {name: gcr.io/cloud-builders/docker, args: ["pull", "postgres:16-alpine"]}' \
    '  - {name: gcr.io/cloud-builders/docker, args: ["tag", "postgres:16-alpine", "'"$REG"'/postgres:16-alpine"]}' \
    '  - {name: gcr.io/cloud-builders/docker, args: ["pull", "python:3.11-slim"]}' \
    '  - {name: gcr.io/cloud-builders/docker, args: ["tag", "python:3.11-slim", "'"$REG"'/python:3.11-slim"]}' \
    'images: ["'"$REG"'/minio:2025.7.23", "'"$REG"'/postgres:16-alpine", "'"$REG"'/python:3.11-slim"]' > "$cfg"
  empty="$(mktemp -d)"
  run gcloud builds submit "$empty" --project "$GCP_PROJECT" --config "$cfg"
  rm -rf "$cfg" "$empty"
  echo "export MINIO_IMAGE=$REG/minio:2025.7.23 POSTGRES_IMAGE=$REG/postgres:16-alpine PYTHON_IMAGE=$REG/python:3.11-slim"
fi

echo
echo "export REGISTRY=$REG"
