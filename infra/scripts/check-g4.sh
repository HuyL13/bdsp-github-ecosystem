#!/usr/bin/env bash
# Gate G4: Trino sees the tables Spark wrote into the Iceberg catalog `lake` and can scan them.
set -euo pipefail
D="$(dirname "${BASH_SOURCE[0]}")"
echo "== Nodes";   bash "$D/trino-sql.sh" "SELECT node_id, coordinator, state FROM system.runtime.nodes"
echo "== Schemas"; bash "$D/trino-sql.sh" "SHOW SCHEMAS FROM lake"
# lake.smoke.events is created by check-g2.sh, so this also works on a fresh cluster
echo "== Scan lake.smoke.events"
n=$(bash "$D/trino-sql.sh" "SELECT count(*) AS n FROM lake.smoke.events" | grep -E '^ *[0-9]+ *$' | tr -d ' ')
echo "rows = $n"
[[ "$n" == 20000 ]] || { echo "G4 CHECK: FAIL (expected 20000; run check-g2.sh first)"; exit 1; }
# listing must work too (it failed while Spark wrote the catalog with schema V0); set -e stops here on error
echo "== Tables in lake.smoke"
bash "$D/trino-sql.sh" "SHOW TABLES FROM lake.smoke"
schemas=$(bash "$D/trino-sql.sh" "SHOW SCHEMAS FROM lake")
if grep -qw curated <<<"$schemas"; then
  echo "== lake.curated"
  bash "$D/trino-sql.sh" "SHOW TABLES FROM lake.curated"
  bash "$D/trino-sql.sh" "SELECT event_date, count(*) AS events FROM lake.curated.events GROUP BY 1 ORDER BY 1"
fi
echo "G4 CHECK: PASS"
