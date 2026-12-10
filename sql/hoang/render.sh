#!/usr/bin/env bash
# Render a query for a UTC [start, end) range; no cluster access.
set -euo pipefail
[[ $# == 3 ]] || { echo 'Usage: bash sql/hoang/render.sh query.sql START_DATE END_DATE' >&2; exit 2; }
query=$1; start=$2; end=$3
for value in "$start" "$end"; do
  [[ "$value" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] &&
    [[ "$(date -u -d "$value" +%F 2>/dev/null)" == "$value" ]] || { echo "Invalid ISO date: $value" >&2; exit 2; }
done
[[ "$start" < "$end" ]] || { echo 'END_DATE must be after START_DATE (exclusive).' >&2; exit 2; }
sed -e "s/{{START_DATE}}/$start/g" -e "s/{{END_DATE}}/$end/g" "$query"
