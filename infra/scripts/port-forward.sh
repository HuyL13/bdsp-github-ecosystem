#!/usr/bin/env bash
# Expose cluster services on localhost for development (Ctrl+C to stop):
#   MinIO S3 API  -> http://localhost:9000
#   MinIO console -> http://localhost:9001
#   Postgres      -> localhost:5432
# Print credentials:  bash infra/scripts/port-forward.sh --creds
set -euo pipefail
NS=bdsp
if [[ "${1:-}" == "--creds" ]]; then
  echo "MINIO user:     $(kubectl -n $NS get secret minio-creds -o jsonpath='{.data.root-user}' | base64 -d)"
  echo "MINIO password: $(kubectl -n $NS get secret minio-creds -o jsonpath='{.data.root-password}' | base64 -d)"
  echo "PG user:        $(kubectl -n $NS get secret postgres-creds -o jsonpath='{.data.user}' | base64 -d)"
  echo "PG password:    $(kubectl -n $NS get secret postgres-creds -o jsonpath='{.data.password}' | base64 -d)"
  exit 0
fi
kubectl -n $NS port-forward svc/minio 9000:9000 9001:9001 &
kubectl -n $NS port-forward svc/postgres 5432:5432 &
trap 'kill $(jobs -p) 2>/dev/null' EXIT
wait
