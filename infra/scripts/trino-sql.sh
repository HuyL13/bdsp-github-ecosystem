#!/usr/bin/env bash
# Run SQL on Trino inside the cluster.
#   bash infra/scripts/trino-sql.sh "SELECT count(*) FROM lake.curated.events"
#   bash infra/scripts/trino-sql.sh < sql/my_query.sql
set -euo pipefail
POD=$(kubectl -n bdsp get pod -l app.kubernetes.io/component=coordinator,app.kubernetes.io/name=trino -o jsonpath='{.items[0].metadata.name}')
if [[ $# -gt 0 ]]; then
  kubectl -n bdsp exec "$POD" -- trino --catalog lake --output-format ALIGNED --execute "$1"
else
  kubectl -n bdsp exec -i "$POD" -- trino --catalog lake --output-format ALIGNED
fi
