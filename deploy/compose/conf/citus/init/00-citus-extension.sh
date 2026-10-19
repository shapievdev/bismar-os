#!/usr/bin/env bash
# Создаёт расширения в основной БД и заводит служебные БД для компонентов,
# которые переиспользуют этот же инстанс PostgreSQL (Temporal, GlitchTip,
# Lakekeeper, MLflow, OpenMetadata, Keycloak) — чтобы не поднимать
# семь отдельных Postgres на ноутбуке.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-'SQL'
    CREATE EXTENSION IF NOT EXISTS citus;
    CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
SQL

# Служебные БД создаются только на координаторе.
if [ "${CITUS_ROLE:-coordinator}" != "coordinator" ]; then
    exit 0
fi

for db in ${SERVICE_DATABASES:-}; do
    exists=$(psql -tAc "SELECT 1 FROM pg_database WHERE datname = '${db}'" \
        --username "$POSTGRES_USER" --dbname postgres)
    if [ "$exists" = "1" ]; then
        echo "init: БД ${db} уже есть"
    else
        echo "init: создаю служебную БД ${db}"
        createdb --username "$POSTGRES_USER" --owner "$POSTGRES_USER" "${db}"
    fi
done
