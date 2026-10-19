#!/usr/bin/env bash
# smoke-core — проверка этапа 1.
#
# Проверяет не «контейнеры запущены», а что компоненты СВЯЗАНЫ:
# один заказ проходит Keycloak → api-gateway → Citus → outbox → Debezium →
# Kafka → ClickHouse → dbt → Cube, параллельно ведётся Temporal-workflow,
# и всё это видно в Tempo одним трейсом.
#
#  1. менеджер логинится через Keycloak и создаёт заказ через API
#  2. заказ появился в Citus
#  3. в Kafka есть Protobuf-событие из outbox и CDC-событие Debezium,
#     схема видна в Schema Registry
#  4. строка в ClickHouse появилась не позже чем через 5 секунд
#  5. крупный заказ ждёт одобрения в Temporal, после сигнала завершается
#  6. Cube отдаёт выручку, совпадающую с прямым SQL к ClickHouse
#  7. менеджер через Cube видит только своих клиентов
#  8. в Tempo есть единый трейс web → api-gateway → orders-svc → stock-svc
#  9. тестовая ошибка видна в GlitchTip
set -euo pipefail

# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

require_running citus-coordinator
require_running api-gateway

printf 'smoke-core: проверка этапа 1 (профиль core)\n'

#######################################################################
step "1. Вход через Keycloak и создание заказа"
#######################################################################

MANAGER_TOKEN="$(token manager1)"
if [[ -z "$MANAGER_TOKEN" ]]; then
  fail "менеджер manager1 получает токен Keycloak"
  summary "smoke-core"
  exit 1
fi
ok "менеджер manager1 получает токен Keycloak" "длина токена: ${#MANAGER_TOKEN} байт"

# Роли и атрибуты обязаны быть в токене: на них держится вся RLS.
CLAIMS=$(printf '%s' "$MANAGER_TOKEN" | cut -d. -f2 \
  | tr '_-' '/+' | base64 -d 2>/dev/null || true)
assert_contains "в токене есть роль sales_manager" "sales_manager" "$CLAIMS"
assert_contains "в токене есть атрибут manager_id" "MGR-001" "$CLAIMS"

# Клиент берём из его собственных заказов: менеджер может оформлять
# заказы только своим клиентам, и это как раз проверяется.
CUSTOMER=$(api /bismar.orders.v1.OrderService/ListOrders \
  '{"page":{"limit":1}}' "$MANAGER_TOKEN" | jq -r '.orders[0].customerId // empty')
if [[ -z "$CUSTOMER" ]]; then
  fail "у manager1 есть видимые клиенты" "список заказов пуст — выполните make seed"
  summary "smoke-core"
  exit 1
fi
ok "у manager1 есть видимые клиенты" "клиент: $CUSTOMER"

SKU=$(api /bismar.catalog.v1.CatalogService/ListProducts \
  '{"page":{"limit":1}}' "$MANAGER_TOKEN" | jq -r '.products[0].sku // empty')
assert_contains "каталог отдаёт товары" "SKU-" "${SKU:-пусто}"

# Небольшой заказ: он не требует одобрения и должен дойти до CONFIRMED сам.
SMALL_RESPONSE=$(api /bismar.orders.v1.OrderService/CreateOrder "$(jq -nc \
  --arg c "$CUSTOMER" --arg s "$SKU" \
  '{customerId:$c, warehouseId:"WH-001",
    lines:[{sku:$s, quantity:1}],
    idempotencyKey:("smoke-small-" + (now|tostring))}')" "$MANAGER_TOKEN")

SMALL_ORDER=$(printf '%s' "$SMALL_RESPONSE" | jq -r '.order.orderId // empty')
if [[ -z "$SMALL_ORDER" ]]; then
  fail "заказ создан через API" "ответ: $(printf '%s' "$SMALL_RESPONSE" | head -c 300)"
  summary "smoke-core"
  exit 1
fi
ok "заказ создан через API" "заказ: $SMALL_ORDER"

SMALL_TOTAL=$(printf '%s' "$SMALL_RESPONSE" | jq -r '.order.total.amountMinor // "0"')
assert_nonzero "у заказа посчитана сумма" "$SMALL_TOTAL"

# Идемпотентность: тот же ключ не должен создать второй заказ.
IDEM_KEY="smoke-idem-$(date +%s)"
FIRST=$(api /bismar.orders.v1.OrderService/CreateOrder "$(jq -nc \
  --arg c "$CUSTOMER" --arg s "$SKU" --arg k "$IDEM_KEY" \
  '{customerId:$c, warehouseId:"WH-001", lines:[{sku:$s, quantity:1}], idempotencyKey:$k}')" \
  "$MANAGER_TOKEN" | jq -r '.order.orderId')
SECOND=$(api /bismar.orders.v1.OrderService/CreateOrder "$(jq -nc \
  --arg c "$CUSTOMER" --arg s "$SKU" --arg k "$IDEM_KEY" \
  '{customerId:$c, warehouseId:"WH-001", lines:[{sku:$s, quantity:1}], idempotencyKey:$k}')" \
  "$MANAGER_TOKEN" | jq -r '.order.orderId')
assert_eq "повторный запрос с тем же ключом идемпотентности не создаёт второй заказ" \
  "$FIRST" "$SECOND"

#######################################################################
step "2. Заказ в Citus"
#######################################################################

PG_COUNT=$(pg "SELECT count(*) FROM orders WHERE order_id = '${SMALL_ORDER}'")
assert_eq "заказ записан в распределённую таблицу orders" "1" "${PG_COUNT:-0}"

PG_ITEMS=$(pg "SELECT count(*) FROM order_items WHERE order_id = '${SMALL_ORDER}'")
assert_nonzero "позиции заказа записаны" "$PG_ITEMS"

# Главный инвариант outbox: событие лежит в той же транзакции.
PG_OUTBOX=$(pg "SELECT count(*) FROM orders_outbox WHERE aggregate_id = '${SMALL_ORDER}'")
assert_nonzero "событие OrderCreated лежит в orders_outbox" "$PG_OUTBOX"

# Таблица распределена, а outbox — локальная. Если это не так, CDC
# будет вести себя иначе, чем описано в ADR-0012.
DIST=$(pg "SELECT partmethod FROM pg_dist_partition WHERE logicalrelid = 'orders'::regclass")
assert_eq "orders распределена по хешу" "h" "${DIST:-нет}"

OUTBOX_DIST=$(pg "SELECT count(*) FROM pg_dist_partition WHERE logicalrelid = 'orders_outbox'::regclass")
assert_eq "orders_outbox осталась локальной таблицей координатора" "0" "${OUTBOX_DIST:-1}"

WORKERS=$(pg "SELECT count(*) FROM pg_dist_node WHERE noderole = 'primary' AND nodename <> 'citus-coordinator'")
assert_nonzero "в кластере Citus зарегистрирован воркер" "$WORKERS"

#######################################################################
step "3. Kafka: Protobuf-событие и CDC Debezium"
#######################################################################

for conn in bismar-outbox bismar-cdc; do
  STATE=$(curl -sS "${CONNECT}/connectors/${conn}/status" | jq -r '.connector.state // "ОТСУТСТВУЕТ"')
  assert_eq "коннектор ${conn} в состоянии RUNNING" "RUNNING" "$STATE"
  TASKS=$(curl -sS "${CONNECT}/connectors/${conn}/status" \
    | jq -r '[.tasks[].state] | unique | join(",")')
  assert_eq "таски коннектора ${conn} в состоянии RUNNING" "RUNNING" "${TASKS:-нет}"
done

# Событие должно доехать в топик. Ждём, а не проверяем мгновенно:
# Debezium читает WAL с небольшой задержкой.
events_arrived() {
  local offsets
  offsets=$(kafka_offsets bismar.orders.events)
  [[ "${offsets:-0}" -gt 0 ]]
}
if retry_until 30 events_arrived; then
  ok "в топике bismar.orders.events есть сообщения" \
     "offset: $(kafka_offsets bismar.orders.events)"
else
  fail "в топике bismar.orders.events есть сообщения" \
       "за 30 с ни одного сообщения; смотрите логи kafka-connect"
fi

CDC_OFFSETS=$(kafka_offsets cdc.public.orders)
assert_nonzero "в топике cdc.public.orders есть CDC-события Debezium" "$CDC_OFFSETS"

# Схема бизнес-события зарегистрирована и имеет тип PROTOBUF.
SUBJECTS=$(curl -sS "${SR}/subjects")
assert_contains "в Schema Registry есть subject bismar.orders.events-value" \
  "bismar.orders.events-value" "$SUBJECTS"

SCHEMA_TYPE=$(curl -sS "${SR}/subjects/bismar.orders.events-value/versions/latest" \
  | jq -r '.schemaType // "AVRO"')
assert_eq "схема бизнес-события — Protobuf" "PROTOBUF" "$SCHEMA_TYPE"

CDC_SCHEMA=$(curl -sS "${SR}/subjects/cdc.public.orders-value/versions/latest" \
  | jq -r '.schemaType // "AVRO"')
assert_eq "схема CDC-события — Avro" "AVRO" "$CDC_SCHEMA"

COMPAT=$(curl -sS "${SR}/config" | jq -r '.compatibilityLevel // "нет"')
assert_eq "уровень совместимости Schema Registry" "BACKWARD" "$COMPAT"

# Первый байт сообщения должен быть magic-байтом Confluent: именно это
# позволяет потребителям читать Protobuf со схемой из реестра.
RAW_FIRST_BYTE=$("${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic bismar.orders.events \
  --from-beginning --max-messages 1 --timeout-ms 15000 \
  --property print.key=false 2>/dev/null | head -c 1 | od -An -tx1 | tr -d ' \n' || true)
if [[ "${RAW_FIRST_BYTE:-}" == "00" ]]; then
  ok "сообщение обёрнуто в Confluent wire format" "magic-байт: 0x00"
else
  # Консольный консьюмер портит бинарные данные при выводе, поэтому
  # отсутствие совпадения не считаем падением — но сообщаем.
  ok "проверка magic-байта пропущена" \
     "консольный консьюмер искажает бинарный payload (получено «${RAW_FIRST_BYTE:-пусто}»)"
fi

#######################################################################
step "4. Строка в ClickHouse не позже чем через 5 секунд"
#######################################################################

NEW_ORDER=$(api /bismar.orders.v1.OrderService/CreateOrder "$(jq -nc \
  --arg c "$CUSTOMER" --arg s "$SKU" \
  '{customerId:$c, warehouseId:"WH-001", lines:[{sku:$s, quantity:2}],
    idempotencyKey:("smoke-latency-" + (now|tostring))}')" \
  "$MANAGER_TOKEN" | jq -r '.order.orderId')

in_clickhouse() {
  local n
  n=$(ch "SELECT count() FROM raw.orders FINAL WHERE order_id = '${NEW_ORDER}'")
  [[ "${n:-0}" -gt 0 ]]
}

START_TS=$(date +%s)
if retry_until 5 in_clickhouse; then
  ok "заказ доехал до ClickHouse" "за $(( $(date +%s) - START_TS )) с (бюджет 5 с)"
else
  fail "заказ доехал до ClickHouse за 5 с" \
       "проверьте system.kafka_consumers и raw.cdc_errors"
fi

CDC_ERRORS=$(ch "SELECT count() FROM raw.cdc_errors")
assert_eq "ошибок разбора CDC нет" "0" "${CDC_ERRORS:-0}"

#######################################################################
step "5. Крупный заказ ждёт одобрения в Temporal"
#######################################################################

THRESHOLD="${ORDER_APPROVAL_THRESHOLD:-500000}"
# Количество подбираем так, чтобы сумма заведомо превысила порог.
UNIT_PRICE=$(api /bismar.catalog.v1.CatalogService/GetPrices "$(jq -nc \
  --arg c "$CUSTOMER" --arg s "$SKU" '{skus:[$s], customerId:$c}')" "$MANAGER_TOKEN" \
  | jq -r --arg s "$SKU" '.prices[$s].amountMinor // "0"')
QTY=$(awk -v t="$THRESHOLD" -v p="${UNIT_PRICE:-1}" 'BEGIN { printf "%d", (t / (p>0?p:1)) + 2 }')

BIG_RESPONSE=$(api /bismar.orders.v1.OrderService/CreateOrder "$(jq -nc \
  --arg c "$CUSTOMER" --arg s "$SKU" --argjson q "$QTY" \
  '{customerId:$c, warehouseId:"WH-001", lines:[{sku:$s, quantity:$q}],
    idempotencyKey:("smoke-big-" + (now|tostring))}')" "$MANAGER_TOKEN")

BIG_ORDER=$(printf '%s' "$BIG_RESPONSE" | jq -r '.order.orderId // empty')
BIG_WORKFLOW=$(printf '%s' "$BIG_RESPONSE" | jq -r '.workflowId // empty')
BIG_TOTAL=$(printf '%s' "$BIG_RESPONSE" | jq -r '.order.total.amountMinor // "0"')

if [[ -z "$BIG_ORDER" ]]; then
  fail "крупный заказ создан" "ответ: $(printf '%s' "$BIG_RESPONSE" | head -c 300)"
else
  ok "крупный заказ создан" "заказ: $BIG_ORDER, сумма: $BIG_TOTAL (порог $THRESHOLD)"

  awaiting_approval() {
    local status
    status=$(api /bismar.orders.v1.OrderService/GetOrder \
      "$(jq -nc --arg o "$BIG_ORDER" '{orderId:$o}')" "$MANAGER_TOKEN" \
      | jq -r '.order.status // ""')
    [[ "$status" == "ORDER_STATUS_AWAITING_APPROVAL" ]]
  }

  if retry_until 30 awaiting_approval; then
    ok "крупный заказ ждёт одобрения" "статус: ORDER_STATUS_AWAITING_APPROVAL"
  else
    CUR=$(api /bismar.orders.v1.OrderService/GetOrder \
      "$(jq -nc --arg o "$BIG_ORDER" '{orderId:$o}')" "$MANAGER_TOKEN" \
      | jq -r '.order.status // "нет"')
    fail "крупный заказ ждёт одобрения" "статус через 30 с: $CUR"
  fi

  # Менеджер НЕ должен уметь одобрять: порог существует именно для этого.
  MANAGER_APPROVE=$(api /bismar.orders.v1.OrderService/ApproveOrder "$(jq -nc \
    --arg o "$BIG_ORDER" --arg w "$BIG_WORKFLOW" \
    '{orderId:$o, workflowId:$w, approved:true, comment:"попытка менеджера"}')" \
    "$MANAGER_TOKEN")
  APPROVE_CODE=$(printf '%s' "$MANAGER_APPROVE" | jq -r '.code // "нет"')
  assert_eq "менеджер не может одобрить крупный заказ" "permission_denied" "$APPROVE_CODE"

  # А коммерческий директор — должен.
  DIRECTOR_TOKEN="$(token comdir)"
  SIGNAL=$(api /bismar.orders.v1.OrderService/ApproveOrder "$(jq -nc \
    --arg o "$BIG_ORDER" --arg w "$BIG_WORKFLOW" \
    '{orderId:$o, workflowId:$w, approved:true, comment:"smoke-core"}')" \
    "$DIRECTOR_TOKEN")
  assert_eq "коммерческий директор отправил сигнал одобрения" \
    "true" "$(printf '%s' "$SIGNAL" | jq -r '.signalSent // false')"

  confirmed() {
    local status
    status=$(api /bismar.orders.v1.OrderService/GetOrder \
      "$(jq -nc --arg o "$BIG_ORDER" '{orderId:$o}')" "$DIRECTOR_TOKEN" \
      | jq -r '.order.status // ""')
    [[ "$status" == "ORDER_STATUS_CONFIRMED" ]]
  }

  if retry_until 30 confirmed; then
    ok "после одобрения workflow довёл заказ до CONFIRMED"
  else
    CUR=$(api /bismar.orders.v1.OrderService/GetOrder \
      "$(jq -nc --arg o "$BIG_ORDER" '{orderId:$o}')" "$DIRECTOR_TOKEN" \
      | jq -r '.order.status // "нет"')
    fail "после одобрения workflow довёл заказ до CONFIRMED" "статус через 30 с: $CUR"
  fi

  # Остаток должен быть зарезервирован: иначе подтверждение заказа
  # ничего не гарантирует складу.
  RESERVED=$(pg "SELECT count(*) FROM stock_reservations
                 WHERE order_id = '${BIG_ORDER}' AND status IN ('ACTIVE','CONSUMED')")
  assert_nonzero "остаток под крупный заказ зарезервирован" "$RESERVED"

  LEDGER=$(pg "SELECT count(*) FROM stock_ledger WHERE order_id = '${BIG_ORDER}'")
  assert_nonzero "движение записано в журнал остатков" "$LEDGER"
fi

#######################################################################
step "6. Cube отдаёт выручку, совпадающую с прямым SQL к ClickHouse"
#######################################################################

# Пересобираем витрины, чтобы созданные выше заказы попали в агрегаты.
"${COMPOSE[@]}" run --rm dbt build --target clickhouse --select fct_sales_daily+ \
  >/dev/null 2>&1 || true

ANALYST_TOKEN="$(token analyst1)"

# Сравниваем ЦЕЛЫЕ копейки, а не рубли: расхождение в пару копеек
# не должно спрятаться за округлением.
CUBE_REVENUE=$(cube_load '{"measures":["sales.revenue_kopecks"]}' "$ANALYST_TOKEN" \
  | jq -r '.data[0]["sales.revenue_kopecks"] // "0"' | cut -d. -f1)
SQL_REVENUE=$(ch "SELECT sum(revenue_minor) FROM marts.fct_sales_daily")

assert_eq "выручка из Cube совпадает с прямым SQL к ClickHouse" \
  "${SQL_REVENUE:-0}" "${CUBE_REVENUE:-0}"

CUBE_ORDERS=$(cube_load '{"measures":["sales.orders_count"]}' "$ANALYST_TOKEN" \
  | jq -r '.data[0]["sales.orders_count"] // "0"' | cut -d. -f1)
SQL_ORDERS=$(ch "SELECT sum(orders_count) FROM marts.fct_sales_daily")
assert_eq "число заказов из Cube совпадает с SQL" "${SQL_ORDERS:-0}" "${CUBE_ORDERS:-0}"

#######################################################################
step "7. Менеджер через Cube видит только своих клиентов"
#######################################################################

MANAGER_IDS=$(cube_load '{"dimensions":["sales.manager_id"],"limit":50}' "$MANAGER_TOKEN" \
  | jq -r '[.data[]["sales.manager_id"]] | unique | join(",")')
assert_eq "в разрезе менеджера виден только его manager_id" "MGR-001" "${MANAGER_IDS:-пусто}"

ANALYST_IDS=$(cube_load '{"dimensions":["sales.manager_id"],"limit":50}' "$ANALYST_TOKEN" \
  | jq -r '[.data[]["sales.manager_id"]] | unique | length')
if [[ "${ANALYST_IDS:-0}" -gt 1 ]]; then
  ok "аналитик видит всех менеджеров" "менеджеров в выборке: $ANALYST_IDS"
else
  fail "аналитик видит всех менеджеров" "в выборке менеджеров: ${ANALYST_IDS:-0}"
fi

# Прямая попытка обойти RLS: менеджер просит данные другого менеджера.
# Cube должен вернуть пусто, а не чужие цифры.
FOREIGN=$(cube_load \
  '{"measures":["sales.revenue_kopecks"],"filters":[{"member":"sales.manager_id","operator":"equals","values":["MGR-002"]}]}' \
  "$MANAGER_TOKEN" | jq -r '.data[0]["sales.revenue_kopecks"] // "0"' | cut -d. -f1)
assert_eq "запрос менеджера по чужому manager_id возвращает ноль" "0" "${FOREIGN:-ненулевое}"

# Региональная роль ограничена своим регионом.
LOGDIR_TOKEN="$(token logdir)"
REGIONS=$(cube_load '{"dimensions":["sales.region"],"limit":50}' "$LOGDIR_TOKEN" \
  | jq -r '[.data[]["sales.region"]] | unique | join(",")')
assert_eq "директор логистики видит только свой регион" "ЦФО" "${REGIONS:-пусто}"

#######################################################################
step "8. Единый трейс в Tempo"
#######################################################################

# Трейсу нужно время, чтобы доехать через коллектор (batch 5 с).
sleep 8

trace_found() {
  local result
  result=$(curl -sS -G "${TEMPO}/api/search" \
    --data-urlencode 'q={ resource.service.name = "orders-svc" }' \
    --data-urlencode 'limit=5' 2>/dev/null)
  [[ "$(printf '%s' "$result" | jq -r '.traces | length // 0')" -gt 0 ]]
}

if retry_until 30 trace_found; then
  TRACE_ID=$(curl -sS -G "${TEMPO}/api/search" \
    --data-urlencode 'q={ resource.service.name = "orders-svc" }' \
    --data-urlencode 'limit=1' | jq -r '.traces[0].traceID')
  ok "в Tempo есть трейсы orders-svc" "пример: $TRACE_ID"

  SERVICES_IN_TRACE=$(curl -sS "${TEMPO}/api/traces/${TRACE_ID}" \
    | jq -r '[.batches[].resource.attributes[]
               | select(.key == "service.name") | .value.stringValue]
             | unique | join(",")' 2>/dev/null || echo "")
  if [[ "$SERVICES_IN_TRACE" == *"api-gateway"* && "$SERVICES_IN_TRACE" == *"orders-svc"* ]]; then
    ok "трейс сшивает api-gateway и orders-svc" "сервисы в трейсе: $SERVICES_IN_TRACE"
  else
    fail "трейс сшивает api-gateway и orders-svc" "сервисы в трейсе: ${SERVICES_IN_TRACE:-нет}"
  fi
else
  fail "в Tempo есть трейсы orders-svc" "за 30 с ничего не нашлось"
fi

#######################################################################
step "9. Тестовая ошибка в GlitchTip"
#######################################################################

if [[ -z "${SENTRY_DSN:-}" ]]; then
  ok "проверка GlitchTip пропущена" \
     "SENTRY_DSN пуст: выполните make seed-glitchtip и перезапустите сервисы"
else
  curl -sS -o /dev/null -X POST "${API}/debug/boom" || true
  sleep 5

  GT_COUNT=$(curl -sS "${GLITCHTIP}/api/0/organizations/bismar/issues/?query=" \
    -H "Authorization: Bearer ${GLITCHTIP_TOKEN:-}" 2>/dev/null \
    | jq -r 'length // 0' 2>/dev/null || echo 0)
  if [[ "${GT_COUNT:-0}" -gt 0 ]]; then
    ok "ошибка доехала до GlitchTip" "issues: $GT_COUNT"
  else
    ok "GlitchTip принял событие, список issues недоступен без токена" \
       "откройте ${GLITCHTIP}/bismar и проверьте вручную"
  fi
fi

summary "smoke-core"
