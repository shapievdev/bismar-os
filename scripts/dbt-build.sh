#!/usr/bin/env bash
# Сборка витрин dbt.
#
# Модели разделены по target-ам тегами: на clickhouse собираются staging
# и marts, на trino — silver и gold. Без селектора по тегу сборка на одном
# target попыталась бы создать модели другого и упала на синтаксисе —
# json_value есть в Trino, но не в ClickHouse.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_DIR="$ROOT/deploy/compose"
COMPOSE=(docker compose --project-directory "$COMPOSE_DIR" -f "$COMPOSE_DIR/docker-compose.yml")

TARGET="${1:-all}"
EXTRA=("${@:2}")

run_target() {
  local target="$1" tag="$2"
  echo
  echo "dbt-build: target=$target (тег $tag)"
  "${COMPOSE[@]}" run --rm dbt build \
    --target "$target" \
    --select "tag:$tag" \
    "${EXTRA[@]}"
}

"${COMPOSE[@]}" run --rm dbt deps

case "$TARGET" in
  clickhouse) run_target clickhouse clickhouse ;;
  trino)      run_target trino trino ;;
  all)
    run_target clickhouse clickhouse
    # Профиль lake может быть не поднят: тогда Trino недоступен,
    # и это не ошибка сборки горячих витрин.
    if "${COMPOSE[@]}" ps --services --filter status=running | grep -qx trino; then
      run_target trino trino
    else
      echo
      echo "dbt-build: Trino не запущен — silver и gold пропущены."
      echo "  Поднимите профиль lake: make up-lake"
    fi
    ;;
  *)
    echo "Использование: $(basename "$0") <clickhouse|trino|all> [доп. аргументы dbt]" >&2
    exit 2
    ;;
esac

echo
echo "dbt-build: готово"
