#!/usr/bin/env bash
# Регистрирует коннекторы Debezium. Идемпотентно: существующий коннектор
# обновляется через PUT /config, а не падает с 409.
#
# Секреты (пароль Debezium) подставляются из окружения в шаблон конфига:
# в репозитории лежат только плейсхолдеры ${...}.
set -euo pipefail

CONNECT="${KAFKA_CONNECT_URL:-http://kafka-connect:8083}"
CONF_DIR=/conf

: "${POSTGRES_HOST:?}" "${POSTGRES_DB:?}" "${DEBEZIUM_USER:?}" "${DEBEZIUM_PASSWORD:?}"
: "${SCHEMA_REGISTRY_URL:?}"

echo "register-connectors: ждём Kafka Connect ${CONNECT}"
for _ in $(seq 1 60); do
    if curl -fsS "${CONNECT}/connectors" >/dev/null 2>&1; then break; fi
    sleep 2
done

render() {
    # Подставляем только известные переменные, чтобы не затронуть
    # ${routedByValue} — его раскрывает сам Debezium во время работы.
    sed \
        -e "s|\${POSTGRES_HOST}|${POSTGRES_HOST}|g" \
        -e "s|\${POSTGRES_DB}|${POSTGRES_DB}|g" \
        -e "s|\${DEBEZIUM_USER}|${DEBEZIUM_USER}|g" \
        -e "s|\${DEBEZIUM_PASSWORD}|${DEBEZIUM_PASSWORD}|g" \
        -e "s|\${SCHEMA_REGISTRY_URL}|${SCHEMA_REGISTRY_URL}|g" \
        "$1"
}

for file in "${CONF_DIR}"/*.json; do
    name=$(jq -r '.name' "$file")
    body=$(render "$file")

    if curl -fsS "${CONNECT}/connectors/${name}" >/dev/null 2>&1; then
        echo "register-connectors: ${name} уже есть, обновляю конфигурацию"
        echo "$body" | jq '.config' \
            | curl -fsS -X PUT -H 'Content-Type: application/json' \
                --data @- "${CONNECT}/connectors/${name}/config" >/dev/null
    else
        echo "register-connectors: создаю ${name}"
        echo "$body" \
            | curl -fsS -X POST -H 'Content-Type: application/json' \
                --data @- "${CONNECT}/connectors" >/dev/null
    fi
done

echo "register-connectors: ждём, пока таски перейдут в RUNNING"
for name in $(curl -fsS "${CONNECT}/connectors" | jq -r '.[]'); do
    for _ in $(seq 1 45); do
        state=$(curl -fsS "${CONNECT}/connectors/${name}/status" | jq -r '.connector.state')
        tasks=$(curl -fsS "${CONNECT}/connectors/${name}/status" \
            | jq -r '[.tasks[].state] | unique | join(",")')
        if [ "$state" = "RUNNING" ] && [ "$tasks" = "RUNNING" ]; then
            echo "register-connectors: ${name} RUNNING"
            break
        fi
        if [ "$state" = "FAILED" ] || [[ "$tasks" == *FAILED* ]]; then
            echo "register-connectors: ${name} упал" >&2
            curl -fsS "${CONNECT}/connectors/${name}/status" | jq . >&2
            exit 1
        fi
        sleep 2
    done
done

echo "register-connectors: готово"
