#!/usr/bin/env bash
# Создаёт топики с нужным числом партиций и политикой очистки.
#
# Автосоздание топиков в брокере выключено специально: число партиций
# определяет параллелизм Flink-джоб и порядок событий по агрегату,
# поэтому оно должно быть в git, а не получаться случайно.
#
# Фактор репликации берётся из .env: локально 1, прод-значение 3
# (deploy/k8s/platform/strimzi/).
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:9092}"
RF="${KAFKA_REPLICATION_FACTOR:-1}"
MIN_ISR="${KAFKA_MIN_INSYNC_REPLICAS:-1}"
CLI=/opt/kafka/bin/kafka-topics.sh

echo "kafka-topics: ждём брокер ${BOOTSTRAP}"
for _ in $(seq 1 60); do
    if $CLI --bootstrap-server "$BOOTSTRAP" --list >/dev/null 2>&1; then break; fi
    sleep 2
done

# topic:partitions:retention_ms:cleanup_policy
TOPICS=(
    # Бизнес-события из outbox. Ключ — aggregate_id, поэтому порядок
    # событий одного заказа сохраняется внутри партиции.
    "bismar.orders.events:6:604800000:delete"
    "bismar.stock.events:6:604800000:delete"

    # CDC. compact для справочников: Flink держит их в broadcast state,
    # и при перезапуске джобы нужен полный актуальный снимок.
    "cdc.public.orders:6:604800000:delete"
    "cdc.public.order_items:6:604800000:delete"
    "cdc.public.stock:6:604800000:delete"
    "cdc.public.products:3:-1:compact"
    "cdc.public.customers:3:-1:compact"
    "cdc.public.sales_plan:1:-1:compact"

    # Результаты Flink-джоб.
    "orders.enriched:6:604800000:delete"
    "alerts.stock:3:2592000000:delete"
)

for spec in "${TOPICS[@]}"; do
    IFS=: read -r name partitions retention policy <<<"$spec"
    if $CLI --bootstrap-server "$BOOTSTRAP" --describe --topic "$name" >/dev/null 2>&1; then
        echo "kafka-topics: ${name} уже есть"
        continue
    fi
    echo "kafka-topics: создаю ${name} (partitions=${partitions}, rf=${RF}, policy=${policy})"
    $CLI --bootstrap-server "$BOOTSTRAP" --create \
        --topic "$name" \
        --partitions "$partitions" \
        --replication-factor "$RF" \
        --config "min.insync.replicas=${MIN_ISR}" \
        --config "retention.ms=${retention}" \
        --config "cleanup.policy=${policy}"
done

echo "kafka-topics: итог"
$CLI --bootstrap-server "$BOOTSTRAP" --list
echo "kafka-topics: готово"
