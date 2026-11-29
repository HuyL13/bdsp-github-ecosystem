#!/usr/bin/env bash
# Gate G1 check: cluster has >= 2 schedulable workers, MinIO is up, buckets exist,
# and a client pod inside the cluster can write/read/delete an object.
set -euo pipefail
NS=bdsp

echo "== Nodes"
kubectl get nodes -L bdsp/role
workers=$(kubectl get nodes --no-headers -l '!node-role.kubernetes.io/control-plane' | wc -l)
[[ "$workers" -ge 2 ]] || { echo "FAIL: need >= 2 worker nodes, found $workers"; exit 1; }

echo "== MinIO pod"
kubectl -n "$NS" get pod -l app=minio -o wide

echo "== Buckets + object round-trip (from inside the cluster)"
kubectl -n "$NS" delete pod g1-check --ignore-not-found >/dev/null
kubectl -n "$NS" run g1-check --restart=Never --image=bitnamilegacy/minio-client:2025.7.21 \
  --overrides='{
    "spec": {"containers": [{
      "name": "g1-check",
      "image": "bitnamilegacy/minio-client:2025.7.21",
      "command": ["/bin/bash", "-c"],
      "args": ["set -e; mc alias set lake http://minio:9000 \"$U\" \"$P\" >/dev/null; mc ls lake; echo hello-g1 > /tmp/t.txt; mc cp /tmp/t.txt lake/raw/_g1/t.txt >/dev/null; test \"$(mc cat lake/raw/_g1/t.txt)\" = hello-g1; mc rm lake/raw/_g1/t.txt >/dev/null; echo ROUNDTRIP_OK"],
      "env": [
        {"name": "U", "valueFrom": {"secretKeyRef": {"name": "minio-creds", "key": "root-user"}}},
        {"name": "P", "valueFrom": {"secretKeyRef": {"name": "minio-creds", "key": "root-password"}}}
      ]
    }]}
  }' >/dev/null
kubectl -n "$NS" wait --for=jsonpath='{.status.phase}'=Succeeded pod/g1-check --timeout=180s >/dev/null || true
out=$(kubectl -n "$NS" logs g1-check)
echo "$out"
kubectl -n "$NS" delete pod g1-check --ignore-not-found >/dev/null

for b in raw warehouse spark-logs; do
  grep -q "$b/" <<<"$out" || { echo "FAIL: bucket $b missing"; exit 1; }
done
grep -q ROUNDTRIP_OK <<<"$out" || { echo "FAIL: object round-trip"; exit 1; }
echo
echo "G1 CHECK: PASS"
