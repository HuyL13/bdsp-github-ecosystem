#!/usr/bin/env bash
# Delete the local kind cluster (ALL data in MinIO/Postgres inside it is lost).
set -euo pipefail
CLUSTER_NAME="${CLUSTER_NAME:-bdsp}"
read -r -p "Delete kind cluster '$CLUSTER_NAME' and all its data? [y/N] " a
[[ "$a" == "y" || "$a" == "Y" ]] && kind delete cluster --name "$CLUSTER_NAME" || echo "Aborted."
