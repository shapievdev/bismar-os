#!/bin/sh
# Накатывает схему Temporal в PostgreSQL.
#
# Образ temporalio/admin-tools — это alpine без bash, поэтому скрипт на sh.
# Схема лежит в /etc/temporal/schema/postgresql/v12.
#
# Используется admin-tools, а не auto-setup: образ auto-setup на Docker Hub
# остановился на ветке 1.23 (VERSIONS.md, решение №7).
set -eu

SCHEMA_ROOT=/etc/temporal/schema/postgresql/v12
export SQL_PLUGIN="${SQL_PLUGIN:-postgres12}"
export SQL_HOST="${SQL_HOST:-citus-coordinator}"
export SQL_PORT="${SQL_PORT:-5432}"

setup_db() {
    db="$1"
    schema_dir="$2"

    echo "temporal-schema: ${db} — ждём PostgreSQL и накатываем схему"
    i=0
    while [ "$i" -lt 60 ]; do
        # setup-schema создаёт служебные таблицы версий. На уже
        # инициализированной БД падает — это нормально, дальше идёт
        # update-schema, который идемпотентен.
        if temporal-sql-tool --database "${db}" setup-schema -v 0.0 >/dev/null 2>&1; then
            echo "temporal-schema: ${db} — схема инициализирована"
            break
        fi
        if temporal-sql-tool --database "${db}" update-schema -d "${schema_dir}" >/dev/null 2>&1; then
            echo "temporal-schema: ${db} — схема уже была, обновлена"
            return 0
        fi
        i=$((i + 1))
        sleep 2
    done

    temporal-sql-tool --database "${db}" update-schema -d "${schema_dir}"
    echo "temporal-schema: ${db} — готово"
}

setup_db "${TEMPORAL_DB}" "${SCHEMA_ROOT}/temporal/versioned"
setup_db "${TEMPORAL_VISIBILITY_DB}" "${SCHEMA_ROOT}/visibility/versioned"

echo "temporal-schema: все схемы накатаны"
