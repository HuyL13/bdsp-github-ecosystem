#!/usr/bin/env bash
# Gate G5: Superset is healthy, admin can log in, datasource `lake` exists and a query runs through it to Trino.
set -euo pipefail
export MSYS_NO_PATHCONV=1   # Git Bash must not rewrite the in-container path
kubectl -n bdsp exec -i deploy/superset -c superset -- /app/.venv/bin/python - <<'PY'
import http.cookiejar
import json
import os
import urllib.request

base = "http://localhost:8088"
op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))


def call(path, data=None, headers=None):
    h = {"Content-Type": "application/json", "Referer": base, **(headers or {})}
    req = urllib.request.Request(base + path, data=json.dumps(data).encode() if data else None, headers=h)
    body = op.open(req, timeout=120).read().decode()
    return json.loads(body) if body.startswith("{") else body


print("health:", call("/health"))
login = {"username": "admin", "password": os.environ["ADMIN_PASSWORD"], "provider": "db", "refresh": True}
auth = {"Authorization": "Bearer " + call("/api/v1/security/login", login)["access_token"]}
db = next(d for d in call("/api/v1/database/", headers=auth)["result"] if d["database_name"] == "lake")
auth["X-CSRFToken"] = call("/api/v1/security/csrf_token/", headers=auth)["result"]
query = {"database_id": db["id"], "schema": "smoke", "sql": "SELECT count(*) AS n FROM lake.smoke.events", "runAsync": False}
res = call("/api/v1/sqllab/execute/", query, auth)
print("query via Superset -> Trino:", res["data"])
assert res["data"][0]["n"] == 20000
print("G5 CHECK: PASS")
PY
