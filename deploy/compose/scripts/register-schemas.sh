#!/bin/sh
# Регистрирует Protobuf-схемы бизнес-событий в Schema Registry
# и выставляет уровень совместимости.
#
# Почему это отдельный шаг, а не работа сервиса:
#   регистрация схемы — операция уровня платформы. Сервис, который регистрирует
#   схему сам, может молча зарегистрировать несовместимую версию в проде.
#   Здесь схема приезжает вместе с деплоем, а Schema Registry проверяет её
#   на BACKWARD-совместимость и отказывает при расхождении. Сервисы только
#   СПРАШИВАЮТ id по subject (services/pkg/schemaregistry).
#
# Формат сообщения в Kafka — Confluent Protobuf wire format:
#   0x00 | schema_id (4 байта BE) | индексы сообщения (varint) | тело protobuf
# Поэтому ByteArrayConverter в коннекторе отдаёт байты как есть,
# а потребители читают их штатным KafkaProtobufDeserializer.
set -eu

SR="${SCHEMA_REGISTRY_URL:-http://schema-registry:8081}"
COMPAT="${SCHEMA_REGISTRY_COMPATIBILITY:-BACKWARD}"
PROTO_DIR=/proto

echo "register-schemas: ждём Schema Registry ${SR}"
i=0
while [ "$i" -lt 60 ]; do
    if curl -fsS "${SR}/subjects" >/dev/null 2>&1; then break; fi
    i=$((i + 1))
    sleep 2
done
curl -fsS "${SR}/subjects" >/dev/null || {
    echo "register-schemas: Schema Registry ${SR} недоступен" >&2
    exit 1
}

echo "register-schemas: ставлю глобальную совместимость ${COMPAT}"
curl -fsS -X PUT -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
    --data "{\"compatibility\":\"${COMPAT}\"}" \
    "${SR}/config" >/dev/null

# register SUBJECT FILE [REFERENCES_JSON]
# Идемпотентно: повторная регистрация того же текста схемы возвращает тот же id.
register() {
    subject="$1"
    file="$2"
    refs="${3:-[]}"

    body=$(jq -n \
        --rawfile schema "$file" \
        --argjson references "$refs" \
        '{schemaType: "PROTOBUF", schema: $schema, references: $references}')

    resp=$(printf '%s' "$body" | curl -sS -w '\n%{http_code}' \
        -X POST -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
        --data @- "${SR}/subjects/${subject}/versions")

    code=$(printf '%s' "$resp" | tail -n1)
    payload=$(printf '%s' "$resp" | sed '$d')

    if [ "$code" != "200" ]; then
        echo "register-schemas: ОШИБКА регистрации ${subject} (HTTP ${code})" >&2
        echo "$payload" >&2
        return 1
    fi

    id=$(printf '%s' "$payload" | jq -r '.id')
    echo "register-schemas: ${subject} -> schema id ${id}"
}

# 1. Общие типы. Регистрируются первыми: на них ссылаются схемы событий.
#    Subject для reference-схемы называется по пути файла — так его видит
#    KafkaProtobufDeserializer при разрешении import-ов.
register "bismar/common/v1/common.proto" \
    "${PROTO_DIR}/bismar/common/v1/common.proto"

COMMON_REF='[{"name":"bismar/common/v1/common.proto","subject":"bismar/common/v1/common.proto","version":1}]'

# 2. Схема событий. Один файл events.proto обслуживает все топики событий:
#    конкретное сообщение внутри файла выбирается индексами сообщения
#    в самом сообщении Kafka, а не отдельным subject-ом.
#    google/protobuf/timestamp.proto не указан в references: это встроенный
#    тип, Schema Registry знает его сам.
for subject in \
    "bismar.orders.events-value" \
    "bismar.stock.events-value" \
    "orders.enriched-value" \
    "alerts.stock-value"
do
    register "$subject" "${PROTO_DIR}/bismar/events/v1/events.proto" "$COMMON_REF"
    # Совместимость на уровне subject-а: явно, чтобы изменение глобального
    # значения не ослабило проверку для бизнес-событий.
    curl -fsS -X PUT -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
        --data "{\"compatibility\":\"${COMPAT}\"}" \
        "${SR}/config/${subject}" >/dev/null
done

echo "register-schemas: зарегистрированные subject-ы"
curl -fsS "${SR}/subjects" | jq -r '.[]' | sed 's/^/  /'

echo "register-schemas: готово"
