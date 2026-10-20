#!/usr/bin/env bash
# smoke-ydb — проверка профиля ydb (этап 4).
#
# Проверка из ТЗ: stock-svc работает на YDB, тесты проходят.
#
# Смысл проверки — не «YDB запустилась», а что ОДИН И ТОТ ЖЕ сервис
# с тем же API даёт тот же результат на другом хранилище журнала.
# Если бы поведение отличалось, интерфейс в services/pkg/ledger был бы
# фикцией.
set -euo pipefail

# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

require_running ydb
require_running stock-svc

printf 'smoke-ydb: проверка профиля ydb (этап 4)\n'

ARCH="$(uname -m)"
if [[ "$ARCH" == "arm64" || "$ARCH" == "aarch64" ]]; then
  ok "платформа: $ARCH" \
     "образ local-ydb только amd64 — работает через эмуляцию; \
функциональные проверки корректны, цифры производительности сравнивать нельзя"
fi

#######################################################################
step "1. YDB поднялась и отвечает"
#######################################################################

HEALTH=$(curl -fsS "http://localhost:${YDB_UI_HOST_PORT:-8765}/viewer/json/healthcheck?enable_service_messages=1" 2>/dev/null || echo '{}')
SELF_CHECK=$(printf '%s' "$HEALTH" | jq -r '.self_check_result // "НЕТ ОТВЕТА"')
assert_eq "self_check_result YDB" "GOOD" "$SELF_CHECK"

#######################################################################
step "2. stock-svc работает на бэкенде ydb"
#######################################################################

# Сервис должен был запуститься с STOCK_LEDGER_BACKEND=ydb: это делает
# цель make up-ydb. Проверяем по readiness-проверке, которая называется
# по выбранному бэкенду.
READY=$("${COMPOSE[@]}" exec -T stock-svc /app/healthcheck -url http://localhost:9013/readyz 2>&1 && echo OK || echo FAIL)
assert_eq "stock-svc готов" "OK" "$READY"

CHECKS=$("${COMPOSE[@]}" exec -T stock-svc sh -c \
  'wget -qO- http://localhost:9013/readyz' 2>/dev/null || echo '{}')
if printf '%s' "$CHECKS" | grep -q 'ledger:ydb'; then
  ok "журнал движений работает на YDB" \
     "readiness: $(printf '%s' "$CHECKS" | jq -c '.checks' 2>/dev/null || echo "$CHECKS")"
else
  fail "журнал движений работает на YDB" \
       "в readiness нет проверки ledger:ydb; сервис поднят на Postgres. \
Выполните: make up-ydb"
  summary "smoke-ydb"
  exit 1
fi

#######################################################################
step "3. Резерв через API пишет движение в журнал YDB"
#######################################################################

MANAGER_TOKEN="$(token manager1)"

CUSTOMER=$(api /bismar.orders.v1.OrderService/ListOrders \
  '{"page":{"limit":1}}' "$MANAGER_TOKEN" | jq -r '.orders[0].customerId // empty')
SKU=$(api /bismar.catalog.v1.CatalogService/ListProducts \
  '{"page":{"limit":1}}' "$MANAGER_TOKEN" | jq -r '.products[0].sku // empty')

if [[ -z "$CUSTOMER" || -z "$SKU" ]]; then
  fail "есть данные для проверки" "выполните make seed"
  summary "smoke-ydb"
  exit 1
fi

BEFORE=$(api /bismar.stock.v1.StockService/ListMovements \
  "$(jq -nc --arg s "$SKU" '{sku:$s, limit:100}')" "$MANAGER_TOKEN" \
  | jq -r '.movements | length')
ok "движений по SKU до проверки" "$BEFORE"

ORDER=$(api /bismar.orders.v1.OrderService/CreateOrder "$(jq -nc \
  --arg c "$CUSTOMER" --arg s "$SKU" \
  '{customerId:$c, warehouseId:"WH-001", lines:[{sku:$s, quantity:3}],
    idempotencyKey:("smoke-ydb-" + (now|tostring))}')" "$MANAGER_TOKEN" \
  | jq -r '.order.orderId // empty')

if [[ -z "$ORDER" ]]; then
  fail "заказ создан" "CreateOrder не вернул заказ"
else
  ok "заказ создан" "$ORDER"
fi

movement_appeared() {
  local n
  n=$(api /bismar.stock.v1.StockService/ListMovements \
    "$(jq -nc --arg s "$SKU" '{sku:$s, limit:100}')" "$MANAGER_TOKEN" \
    | jq -r '.movements | length')
  [[ "${n:-0}" -gt "${BEFORE:-0}" ]]
}

if retry_until 60 movement_appeared; then
  AFTER=$(api /bismar.stock.v1.StockService/ListMovements \
    "$(jq -nc --arg s "$SKU" '{sku:$s, limit:100}')" "$MANAGER_TOKEN" \
    | jq -r '.movements | length')
  ok "движение записано в журнал YDB" "движений стало: $AFTER"
else
  fail "движение записано в журнал YDB за 60 с" \
       "резерв не создал запись; SVC=stock-svc make logs"
fi

#######################################################################
step "4. Журнал в YDB отдаёт корректные данные"
#######################################################################

MOVEMENTS=$(api /bismar.stock.v1.StockService/ListMovements \
  "$(jq -nc --arg s "$SKU" '{sku:$s, limit:10}')" "$MANAGER_TOKEN")

LAST_TYPE=$(printf '%s' "$MOVEMENTS" | jq -r '.movements[0].movementType // "нет"')
assert_eq "тип последнего движения — резерв" "MOVEMENT_TYPE_RESERVE" "$LAST_TYPE"

LAST_SKU=$(printf '%s' "$MOVEMENTS" | jq -r '.movements[0].sku // "нет"')
assert_eq "SKU в движении совпадает с запрошенным" "$SKU" "$LAST_SKU"

HAS_TIMESTAMP=$(printf '%s' "$MOVEMENTS" | jq -r '.movements[0].occurredAt // "нет"')
if [[ "$HAS_TIMESTAMP" != "нет" && "$HAS_TIMESTAMP" != "null" ]]; then
  ok "у движения есть метка времени" "$HAS_TIMESTAMP"
else
  fail "у движения есть метка времени" "occurredAt пуст — Timestamp не доехал из YDB"
fi

# Порядок: журнал читается как «последние N», значит сверху новейшее.
ORDERED=$(printf '%s' "$MOVEMENTS" | jq -r '
  [.movements[].occurredAt] as $ts
  | if ($ts | length) < 2 then "мало данных"
    elif ($ts == ($ts | sort | reverse)) then "по убыванию"
    else "НЕ упорядочено" end')
if [[ "$ORDERED" == "по убыванию" || "$ORDERED" == "мало данных" ]]; then
  ok "движения отдаются новейшими сверху" "$ORDERED"
else
  fail "движения отдаются новейшими сверху" "$ORDERED"
fi

#######################################################################
step "5. Идемпотентность записи в YDB"
#######################################################################

# Повторный резерв с тем же ключом идемпотентности не должен удвоить
# движения: в реализации YDB это обеспечивает UPSERT по первичному ключу.
IDEM="smoke-ydb-idem-$(date +%s)"
COUNT_BEFORE=$(api /bismar.stock.v1.StockService/ListMovements \
  "$(jq -nc --arg s "$SKU" '{sku:$s, limit:200}')" "$MANAGER_TOKEN" \
  | jq -r '.movements | length')

for _ in 1 2; do
  api /bismar.stock.v1.StockService/ReserveStock "$(jq -nc \
    --arg s "$SKU" --arg k "$IDEM" \
    '{orderId:"ORD-SMOKE-IDEM", warehouseId:"WH-001",
      lines:[{sku:$s, quantity:1}], idempotencyKey:$k}')" "$MANAGER_TOKEN" >/dev/null
done

sleep 3
COUNT_AFTER=$(api /bismar.stock.v1.StockService/ListMovements \
  "$(jq -nc --arg s "$SKU" '{sku:$s, limit:200}')" "$MANAGER_TOKEN" \
  | jq -r '.movements | length')

DELTA=$(( COUNT_AFTER - COUNT_BEFORE ))
if (( DELTA <= 1 )); then
  ok "повторный резерв с тем же ключом не удвоил движения" \
     "движений добавилось: $DELTA"
else
  fail "повторный резерв с тем же ключом не удвоил движения" \
       "движений добавилось: $DELTA, ожидалось не больше 1"
fi

#######################################################################
step "6. Бенчмарк записи"
#######################################################################

echo "  прогоняю бенчмарк на YDB (5000 движений)…"
BENCH=$("${COMPOSE[@]}" run --rm \
  -e STOCK_LEDGER_BACKEND=ydb \
  -e BENCH_MOVEMENTS=5000 \
  -e BENCH_BATCH=100 \
  ledger-bench 2>&1 | grep '^bench_result' || echo "")

if [[ -n "$BENCH" ]]; then
  ok "бенчмарк YDB завершился" "$BENCH"
else
  fail "бенчмарк YDB завершился" "строка bench_result не найдена в выводе"
fi

echo
echo "  Сравнение с Postgres: make bench-ledger"
if [[ "$ARCH" == "arm64" || "$ARCH" == "aarch64" ]]; then
  echo "  Напоминание: на arm64 YDB работает через эмуляцию,"
  echo "  прямое сравнение производительности с Postgres некорректно."
fi

summary "smoke-ydb"
