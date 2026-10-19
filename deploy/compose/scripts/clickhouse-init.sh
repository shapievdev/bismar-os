#!/usr/bin/env bash
# Накатывает DDL ClickHouse и переключает режим приёма.
#
# Плейсхолдеры {kafka_bootstrap} и {schema_registry_url} подставляются здесь,
# а не хардкодятся в DDL: в k8s-режиме адреса другие, а файлы те же.
set -euo pipefail

CH_HOST="${CLICKHOUSE_HOST:-clickhouse}"
CH_USER="${CLICKHOUSE_USER}"
CH_PASS="${CLICKHOUSE_PASSWORD}"
MODE="${CLICKHOUSE_INGEST_MODE:-kafka_engine}"
KAFKA="${KAFKA_BOOTSTRAP:-kafka:9092}"
SR="${SCHEMA_REGISTRY_URL:-http://schema-registry:8081}"
DDL_DIR=/ddl

ch() {
    clickhouse-client --host "$CH_HOST" --user "$CH_USER" --password "$CH_PASS" "$@"
}

echo "clickhouse-init: ждём сервер ${CH_HOST}"
for _ in $(seq 1 60); do
    if ch -q "SELECT 1" >/dev/null 2>&1; then break; fi
    sleep 2
done
ch -q "SELECT 1" >/dev/null || {
    echo "clickhouse-init: сервер ${CH_HOST} недоступен" >&2
    exit 1
}

for file in "${DDL_DIR}"/[0-9]*.sql; do
    echo "clickhouse-init: применяю $(basename "$file")"
    sed -e "s|{kafka_bootstrap}|${KAFKA}|g" \
        -e "s|{schema_registry_url}|${SR}|g" \
        "$file" \
        | ch --multiquery --queries-file /dev/stdin
done

# Режим приёма.
#
# В режиме flink materialized views ОТСОЕДИНЯЮТСЯ, а не удаляются: вернуться
# к стартовому режиму можно одним ATTACH, не потеряв накопленные данные
# и не пересоздавая таблицы.
MVS=(
    "raw.orders_mv"
    "raw.order_items_mv"
    "raw.products_mv"
    "raw.customers_mv"
    "raw.stock_mv"
    "raw.sales_plan_mv"
    "raw.orders_cdc_errors_mv"
    "raw.order_items_cdc_errors_mv"
    "raw.stock_cdc_errors_mv"
)

case "$MODE" in
    kafka_engine)
        echo "clickhouse-init: режим приёма kafka_engine — включаю materialized views"
        for mv in "${MVS[@]}"; do
            ch -q "ATTACH TABLE IF NOT EXISTS ${mv}" 2>/dev/null \
                || echo "  ${mv}: уже подключено"
        done
        ;;
    flink)
        echo "clickhouse-init: режим приёма flink — отсоединяю materialized views"
        for mv in "${MVS[@]}"; do
            ch -q "DETACH TABLE IF EXISTS ${mv}" \
                || echo "  ${mv}: уже отсоединено"
        done
        ;;
    *)
        echo "clickhouse-init: неизвестный CLICKHOUSE_INGEST_MODE=${MODE}" >&2
        echo "  допустимые значения: kafka_engine, flink" >&2
        exit 1
        ;;
esac

echo "clickhouse-init: таблицы"
ch -q "
    SELECT database, name, engine
    FROM system.tables
    WHERE database IN ('raw','marts') AND NOT startsWith(name, '.')
    ORDER BY database, name
    FORMAT PrettyCompact"

echo "clickhouse-init: готово (режим ${MODE})"
