#!/usr/bin/env bash
# Роль для Debezium.
#
# Публикацию Debezium НЕ создаёт сам (publication.autocreate.mode=disabled
# в конфигах коннекторов): её заводит миграция goose. Так состав таблиц под
# CDC лежит в git, а не зависит от порядка старта коннекторов.
# Поэтому роли достаточно LOGIN + REPLICATION + SELECT.
set -euo pipefail

if [ "${CITUS_ROLE:-coordinator}" != "coordinator" ]; then
    exit 0
fi

: "${DEBEZIUM_USER:?DEBEZIUM_USER is required}"
: "${DEBEZIUM_PASSWORD:?DEBEZIUM_PASSWORD is required}"

exists=$(psql -tAc "SELECT 1 FROM pg_roles WHERE rolname = '${DEBEZIUM_USER}'" \
    --username "$POSTGRES_USER" --dbname "$POSTGRES_DB")

if [ "$exists" = "1" ]; then
    echo "init: роль ${DEBEZIUM_USER} уже есть, обновляю пароль"
    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
        -c "ALTER ROLE \"${DEBEZIUM_USER}\" WITH LOGIN REPLICATION PASSWORD '${DEBEZIUM_PASSWORD}'"
else
    echo "init: создаю роль ${DEBEZIUM_USER}"
    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
        -c "CREATE ROLE \"${DEBEZIUM_USER}\" WITH LOGIN REPLICATION PASSWORD '${DEBEZIUM_PASSWORD}'"
fi

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-SQL
    GRANT CONNECT ON DATABASE "${POSTGRES_DB}" TO "${DEBEZIUM_USER}";
    GRANT USAGE ON SCHEMA public TO "${DEBEZIUM_USER}";
    GRANT SELECT ON ALL TABLES IN SCHEMA public TO "${DEBEZIUM_USER}";
    ALTER DEFAULT PRIVILEGES IN SCHEMA public
        GRANT SELECT ON TABLES TO "${DEBEZIUM_USER}";
SQL
