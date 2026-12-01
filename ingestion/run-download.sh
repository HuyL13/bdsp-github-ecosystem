#!/usr/bin/env bash
# Run the downloader as a K8s Job on the cluster and wait for it.
#   bash ingestion/run-download.sh 2024-01-10 2024-01-16          # whole days (UTC)
#   bash ingestion/run-download.sh 2024-01-10T00 2024-01-10T05 8  # hour range, 8 parallel downloads
set -euo pipefail
cd "$(dirname "$0")"
[[ $# -ge 1 ]] || { sed -n '2,4p' "$0"; exit 1; }
START="$1"; END="${2:-$1}"; WORKERS="${3:-4}"
NAME="download-$(echo "$START-$END" | tr 'T' '-' | tr '[:upper:]' '[:lower:]')"

kubectl -n bdsp create configmap downloader --from-file=downloader.py --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n bdsp delete job "$NAME" --ignore-not-found >/dev/null
sed -e "s|\${NAME}|$NAME|g; s|\${START}|$START|g; s|\${END}|$END|g; s|\${WORKERS}|$WORKERS|g" \
  k8s/download-job.yaml | kubectl apply -f -

echo "==> Waiting for job/$NAME (logs: kubectl -n bdsp logs -f job/$NAME)"
while true; do
  ok=$(kubectl -n bdsp get job "$NAME" -o jsonpath='{.status.succeeded}')
  bad=$(kubectl -n bdsp get job "$NAME" -o jsonpath='{.status.conditions[?(@.type=="Failed")].status}')
  [[ "$ok" == 1 || "$bad" == True ]] && break
  sleep 10
done
kubectl -n bdsp logs "job/$NAME" | grep -E '"failed"|"missing"|SUMMARY' || true
[[ "$ok" == 1 ]]
