#!/usr/bin/env bash
# Генерирует демо-данные.
#
# Порядок важен: сначала данные в Citus, потом сборка витрин dbt.
# Без второго шага сводка в вебе будет пустой, хотя заказы уже есть —
# витрины собирает dbt, а не триггер в БД.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_DIR="$ROOT/deploy/compose"
COMPOSE=(docker compose --project-directory "$COMPOSE_DIR" -f "$COMPOSE_DIR/docker-compose.yml")

echo "seed: наполняю Citus"
"${COMPOSE[@]}" run --rm seed

echo "seed: ждём, пока CDC доедет до ClickHouse"
# Debezium снимает начальный снимок таблиц; на 50 000 заказов это
# десятки секунд. Ждём появления строк, а не фиксированную паузу.
for i in $(seq 1 60); do
  count=$("${COMPOSE[@]}" exec -T clickhouse clickhouse-client \
      --user "${CLICKHOUSE_USER}" --password "${CLICKHOUSE_PASSWORD}" \
      -q "SELECT count() FROM raw.orders" 2>/dev/null || echo 0)
  if [[ "${count:-0}" -gt 0 ]]; then
    echo "seed: в raw.orders уже $count строк"
    break
  fi
  sleep 5
done

echo "seed: собираю витрины dbt"
"${COMPOSE[@]}" run --rm dbt deps
"${COMPOSE[@]}" run --rm dbt build --target clickhouse

echo "seed: готово. Откройте http://localhost:3000"
