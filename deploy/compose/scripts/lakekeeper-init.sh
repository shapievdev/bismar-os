#!/usr/bin/env bash
# Инициализация Lakekeeper: bootstrap сервера и создание warehouse.
#
# Без этого шага каталог отвечает на /config, но любой запрос к таблицам
# падает: warehouse — это сущность Lakekeeper, которая задаёт, в какой
# бакет писать и какими ключами, и её нужно создать явно.
#
# Идемпотентно: уже инициализированный сервер и существующий warehouse
# не ошибка.
set -euo pipefail

LK="${LAKEKEEPER_URL:-http://lakekeeper:8181}"
WAREHOUSE="${ICEBERG_WAREHOUSE:-bismar}"

: "${S3_ENDPOINT:?}" "${S3_ACCESS_KEY:?}" "${S3_SECRET_KEY:?}"
: "${S3_BUCKET_WAREHOUSE:?}" "${S3_REGION:?}"

echo "lakekeeper-init: ждём сервер ${LK}"
for _ in $(seq 1 60); do
    if curl -fsS "${LK}/health" >/dev/null 2>&1; then break; fi
    sleep 2
done
curl -fsS "${LK}/health" >/dev/null || {
    echo "lakekeeper-init: сервер ${LK} недоступен" >&2
    exit 1
}

# ---------------------------------------------------------------- bootstrap
# Первый запуск требует bootstrap: он создаёт служебный проект.
BOOTSTRAP_CODE=$(curl -sS -o /tmp/lk-bootstrap.json -w '%{http_code}' \
    -X POST "${LK}/management/v1/bootstrap" \
    -H 'Content-Type: application/json' \
    -d '{"accept-terms-of-use": true}')

case "$BOOTSTRAP_CODE" in
    2*)   echo "lakekeeper-init: сервер инициализирован" ;;
    400|409) echo "lakekeeper-init: сервер уже был инициализирован" ;;
    *)
        echo "lakekeeper-init: bootstrap вернул ${BOOTSTRAP_CODE}" >&2
        cat /tmp/lk-bootstrap.json >&2 || true
        exit 1
        ;;
esac

# ---------------------------------------------------------------- warehouse
EXISTING=$(curl -fsS "${LK}/management/v1/warehouse" 2>/dev/null \
    | jq -r --arg w "$WAREHOUSE" '[.warehouses[]? | select(.name == $w)] | length' \
    2>/dev/null || echo 0)

if [[ "${EXISTING:-0}" -gt 0 ]]; then
    echo "lakekeeper-init: warehouse ${WAREHOUSE} уже существует"
else
    echo "lakekeeper-init: создаю warehouse ${WAREHOUSE}"

    # path-style-access обязателен: SeaweedFS не поддерживает
    # virtual-hosted-style адресацию бакетов, и без этого флага
    # Lakekeeper обратится к <bucket>.seaweedfs:8333.
    BODY=$(jq -n \
        --arg name "$WAREHOUSE" \
        --arg bucket "$S3_BUCKET_WAREHOUSE" \
        --arg endpoint "$S3_ENDPOINT" \
        --arg region "$S3_REGION" \
        --arg key "$S3_ACCESS_KEY" \
        --arg secret "$S3_SECRET_KEY" \
        '{
          "warehouse-name": $name,
          "storage-profile": {
            "type": "s3",
            "bucket": $bucket,
            "key-prefix": "warehouse",
            "endpoint": $endpoint,
            "region": $region,
            "path-style-access": true,
            "flavor": "s3-compat"
          },
          "storage-credential": {
            "type": "s3",
            "credential-type": "access-key",
            "aws-access-key-id": $key,
            "aws-secret-access-key": $secret
          }
        }')

    CODE=$(printf '%s' "$BODY" | curl -sS -o /tmp/lk-wh.json -w '%{http_code}' \
        -X POST "${LK}/management/v1/warehouse" \
        -H 'Content-Type: application/json' --data @-)

    if [[ ! "$CODE" =~ ^2 ]]; then
        echo "lakekeeper-init: создание warehouse вернуло ${CODE}" >&2
        cat /tmp/lk-wh.json >&2 || true
        exit 1
    fi
    echo "lakekeeper-init: warehouse ${WAREHOUSE} создан"
fi

# ---------------------------------------------------------------- namespaces
# Слои lakehouse. bronze создаёт Flink-джоба сама, но silver и gold
# нужны dbt до первой сборки: dbt не создаёт namespace в Iceberg.
for ns in bronze silver gold; do
    CODE=$(curl -sS -o /dev/null -w '%{http_code}' \
        -X POST "${LK}/catalog/v1/${WAREHOUSE}/namespaces" \
        -H 'Content-Type: application/json' \
        -d "{\"namespace\": [\"${ns}\"]}")
    case "$CODE" in
        2*)  echo "lakekeeper-init: namespace ${ns} создан" ;;
        409) echo "lakekeeper-init: namespace ${ns} уже есть" ;;
        *)   echo "lakekeeper-init: namespace ${ns} — код ${CODE}" >&2 ;;
    esac
done

echo "lakekeeper-init: конфигурация каталога"
curl -fsS "${LK}/catalog/v1/config?warehouse=${WAREHOUSE}" | jq . || true

echo "lakekeeper-init: namespaces"
curl -fsS "${LK}/catalog/v1/${WAREHOUSE}/namespaces" | jq -r '.namespaces[]? | join(".")' || true

echo "lakekeeper-init: готово"
