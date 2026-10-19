#!/usr/bin/env bash
# dbt parse без подключения к БД: проверяет синтаксис моделей, ref/source и контракты.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT/data/dbt"
export DBT_PROFILES_DIR="$ROOT/data/dbt"

if command -v dbt >/dev/null 2>&1; then
  for target in clickhouse trino; do
    echo "--- dbt parse --target $target"
    dbt parse --target "$target" --no-send-anonymous-usage-stats
  done
elif command -v docker >/dev/null 2>&1; then
  docker build -q -t bismar/dbt:lint -f "$ROOT/deploy/compose/images/dbt/Dockerfile" "$ROOT" >/dev/null
  for target in clickhouse trino; do
    echo "--- dbt parse --target $target (в контейнере)"
    docker run --rm -v "$ROOT/data/dbt:/dbt" -w /dbt bismar/dbt:lint \
      parse --target "$target" --no-send-anonymous-usage-stats
  done
else
  echo "  (dbt и docker недоступны — пропущено)"
fi
