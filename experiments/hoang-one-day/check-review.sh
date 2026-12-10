#!/usr/bin/env bash
# Recheck SQL on existing data only; never download or modify curated tables.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
[[ $# == 3 ]] || { echo 'Usage: bash experiments/hoang-one-day/check-review.sh START END OUTPUT_DIR'; exit 2; }
start=$1; end=$2; out=$3
bash sql/hoang/render.sh sql/hoang/00_reconcile.sql "$start" "$end" >/dev/null
mkdir -p "$out"
for query in sql/hoang/0[0-5]_*.sql; do
  name=$(basename "$query" .sql)
  [[ ! -e "$out/$name.log" ]] || { echo "Refusing to overwrite $out/$name.log"; exit 2; }
  sql=$(bash sql/hoang/render.sh "$query" "$start" "$end")
  bash infra/scripts/trino-sql.sh "$sql" > "$out/$name.log" 2>&1
  echo "PASS: $name"
done
# A repo appearing in two months must contribute two groups, not one.
fixture="WITH fixture(id, repo_id, actor_id, created_at) AS (
  VALUES ('a', 1, 10, TIMESTAMP '2024-01-31 23:00:00'),
         ('b', 1, 10, TIMESTAMP '2024-02-01 00:00:00'),
         ('c', 2, 20, TIMESTAMP '2024-02-01 01:00:00')
)"
sql=$(bash sql/hoang/render.sh sql/hoang/00_reconcile.sql 2024-01-31 2024-02-02 | sed 's/lake.curated.events/fixture/g')
bash infra/scripts/trino-sql.sh "$fixture $sql" > "$out/multi-month-fixture.log" 2>&1
grep -Eq 'true *\| *3 *\| *2 *\| *2 *\| *3' "$out/multi-month-fixture.log"
echo 'MULTI_MONTH_RECONCILIATION_PASS: events=3 repos=2 repo_month_groups=3'
