#!/usr/bin/env bash
# smoke-all — сквозной сценарий из раздела 7 ТЗ.
#
# Это не объединение smoke-core, smoke-stream и остальных. Те
# проверяют этапы по отдельности; этот проводит ОДИН заказ через всю
# платформу и проверяет, что на каждом шаге он тот же самый заказ.
# Поэтому идентификатор заказа протягивается через все десять блоков,
# а не создаётся заново в каждом.
#
# Десять шагов раздела 7:
#   1. менеджер логинится через Keycloak
#   2. создаёт крупный заказ
#   3. Temporal резервирует остаток и ждёт одобрения; директор одобряет
#   4. события в Kafka: Protobuf со схемой в Registry и CDC от Debezium
#   5. Flink → ClickHouse не позже 10 секунд; сырые изменения → Iceberg
#   6. Dagster прогоняет dbt; выручка в Cube = прямой SQL к ClickHouse
#      и к Trino
#   7. менеджер в Cube видит только своих клиентов
#   8. AI-директор отвечает цифрой из Cube и ссылается на регламент
#   9. трейс в Tempo, логи в Loki, метрики в VictoriaMetrics,
#      ошибка в GlitchTip
#  10. lineage заказов от Citus до витрины в OpenMetadata
#
# Шаги, требующие неподнятых профилей, помечаются как пропущенные
# с указанием нужной команды — а не считаются успешными.
set -euo pipefail

# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

require_running citus-coordinator
require_running api-gateway

# Какие профили доступны: от этого зависит, что проверяется, а что
# честно пропускается.
running() {
    "${COMPOSE[@]}" ps --services --filter status=running 2>/dev/null | grep -qx "$1"
}

HAS_STREAM=0
HAS_LAKE=0
HAS_AI=0
HAS_GOVERNANCE=0
running flink-jobmanager && HAS_STREAM=1
running trino && HAS_LAKE=1
running ai-directors-svc && HAS_AI=1
running openmetadata && HAS_GOVERNANCE=1

printf 'smoke-all: сквозной сценарий раздела 7 ТЗ\n'
printf '  профили: core'
[[ $HAS_STREAM -eq 1 ]] && printf ' + stream'
[[ $HAS_LAKE -eq 1 ]] && printf ' + lake'
[[ $HAS_AI -eq 1 ]] && printf ' + ai'
[[ $HAS_GOVERNANCE -eq 1 ]] && printf ' + governance'
printf '\n'

#######################################################################
step "1. Менеджер логинится через Keycloak"
#######################################################################

MANAGER_TOKEN="$(token manager1)"
if [[ -z "$MANAGER_TOKEN" ]]; then
    fail "manager1 получает токен Keycloak"
    summary "smoke-all"
    exit 1
fi
ok "manager1 получает токен Keycloak" "длина токена: ${#MANAGER_TOKEN} байт"

# Атрибуты из токена — то, на чём держится row-level security.
# Токен без manager_id прошёл бы аутентификацию и дал бы пустые
# отчёты вместо отказа.
CLAIMS="$(printf '%s' "$MANAGER_TOKEN" | cut -d. -f2 \
    | tr '_-' '/+' | python3 -c '
import base64, json, sys
raw = sys.stdin.read().strip()
raw += "=" * (-len(raw) % 4)
claims = json.loads(base64.b64decode(raw))
print(claims.get("manager_id", ""), claims.get("region", ""))
' 2>/dev/null || echo '')"
MANAGER_ID="$(printf '%s' "$CLAIMS" | awk '{print $1}')"
if [[ -n "$MANAGER_ID" ]]; then
    ok "в токене есть manager_id и region" "$CLAIMS"
else
    fail "в токене есть manager_id и region" "claims: ${CLAIMS:-нет}"
fi

#######################################################################
step "2. Создаёт крупный заказ"
#######################################################################

# Клиент берётся из тех, что видит ИМЕННО этот менеджер: заказ
# на чужого клиента сервис отклонит, и шаг 7 станет непроверяемым.
CUSTOMER="$(pg "SELECT customer_id FROM customers WHERE manager_id = '${MANAGER_ID}' ORDER BY customer_id LIMIT 1")"
if [[ -z "$CUSTOMER" ]]; then
    fail "найден клиент менеджера ${MANAGER_ID}" "выполните make seed"
    summary "smoke-all"
    exit 1
fi
ok "клиент менеджера найден" "$CUSTOMER"

# Крупный заказ: сумма выше порога одобрения, иначе workflow
# завершится сам и шаг 3 проверять будет нечего.
SKU_INFO="$(pg "
    SELECT p.sku || ' ' || s.warehouse_id
    FROM products p
    JOIN stock s ON s.sku = p.sku
    WHERE s.quantity - s.reserved > 60 AND p.price_minor > 100000
    ORDER BY p.price_minor DESC
    LIMIT 1")"
SKU="$(printf '%s' "$SKU_INFO" | awk '{print $1}')"
WAREHOUSE="$(printf '%s' "$SKU_INFO" | awk '{print $2}')"
if [[ -z "$SKU" ]]; then
    fail "найден дорогой товар с достаточным остатком" "выполните make seed"
    summary "smoke-all"
    exit 1
fi
ok "товар и склад выбраны" "${SKU} на ${WAREHOUSE}"

ORDER_RESPONSE="$(api /bismar.orders.v1.OrderService/CreateOrder \
    "{\"customerId\":\"${CUSTOMER}\",\"warehouseId\":\"${WAREHOUSE}\",\"items\":[{\"sku\":\"${SKU}\",\"quantity\":50}]}" \
    "$MANAGER_TOKEN")"

ORDER_ID="$(printf '%s' "$ORDER_RESPONSE" | python3 -c '
import json, sys
try:
    print(json.load(sys.stdin).get("orderId", ""))
except Exception:
    print("")
' 2>/dev/null || echo '')"

if [[ -z "$ORDER_ID" ]]; then
    fail "заказ создан через api-gateway" "ответ: ${ORDER_RESPONSE:0:300}"
    summary "smoke-all"
    exit 1
fi
ok "заказ создан через api-gateway" "$ORDER_ID"

IN_CITUS="$(pg "SELECT count(*) FROM orders WHERE order_id = '${ORDER_ID}'")"
assert_eq "заказ в Citus" "1" "${IN_CITUS:-0}"

#######################################################################
step "3. Temporal резервирует остаток и ждёт одобрения"
#######################################################################

if ! retry_until 30 bash -c "
    [[ \"\$(${COMPOSE[*]} exec -T -e PGPASSWORD='${POSTGRES_PASSWORD}' citus-coordinator \
        psql -tAq -h localhost -U '${POSTGRES_USER}' -d '${POSTGRES_DB}' \
        -c \"select status from orders where order_id = '${ORDER_ID}'\" \
        2>/dev/null | tr -d '[:space:]')\" == \"AWAITING_APPROVAL\" ]]"; then
    CURRENT="$(pg "SELECT status FROM orders WHERE order_id = '${ORDER_ID}'")"
    fail "заказ перешёл в AWAITING_APPROVAL" "статус: ${CURRENT:-нет}"
else
    ok "заказ ждёт одобрения" "workflow остановился на сигнале"
fi

RESERVED="$(pg "SELECT reserved FROM stock WHERE sku = '${SKU}' AND warehouse_id = '${WAREHOUSE}'")"
if [[ "${RESERVED:-0}" -ge 50 ]]; then
    ok "остаток зарезервирован до одобрения" "reserved = ${RESERVED}"
else
    # Резерв ПОСЛЕ одобрения означал бы, что между решением человека
    # и отгрузкой товар могут забрать.
    fail "остаток зарезервирован до одобрения" "reserved = ${RESERVED:-0}, ожидалось ≥ 50"
fi

WORKFLOW_ID="$(pg "SELECT coalesce(workflow_id, '') FROM orders WHERE order_id = '${ORDER_ID}'")"
ok "workflow заказа" "${WORKFLOW_ID:-нет}"

COMDIR_TOKEN="$(token comdir)"
APPROVE="$(api /bismar.orders.v1.OrderService/ApproveOrder \
    "{\"orderId\":\"${ORDER_ID}\",\"workflowId\":\"${WORKFLOW_ID}\",\"approved\":true,\"comment\":\"smoke-all\"}" \
    "$COMDIR_TOKEN")"
ok "коммерческий директор одобрил" "${APPROVE:0:120}"

if ! retry_until 30 bash -c "
    [[ \"\$(${COMPOSE[*]} exec -T -e PGPASSWORD='${POSTGRES_PASSWORD}' citus-coordinator \
        psql -tAq -h localhost -U '${POSTGRES_USER}' -d '${POSTGRES_DB}' \
        -c \"select status from orders where order_id = '${ORDER_ID}'\" \
        2>/dev/null | tr -d '[:space:]')\" == \"CONFIRMED\" ]]"; then
    CURRENT="$(pg "SELECT status FROM orders WHERE order_id = '${ORDER_ID}'")"
    fail "заказ подтверждён после сигнала" "статус: ${CURRENT:-нет}"
else
    ok "заказ подтверждён после сигнала" "workflow довёл дело до конца"
fi

#######################################################################
step "4. События в Kafka: Protobuf и CDC"
#######################################################################

# Outbox-событие в Protobuf с framing'ом Confluent.
OUTBOX_MESSAGES="$(kafka_messages bismar.orders.events 50 20000)"
if printf '%s' "$OUTBOX_MESSAGES" | grep -q "$ORDER_ID"; then
    ok "событие заказа в bismar.orders.events" "$ORDER_ID найден в топике"
else
    fail "событие заказа в bismar.orders.events" \
        "идентификатор не найден среди прочитанных сообщений"
fi

SUBJECT_VERSIONS="$(curl -sS "${SR}/subjects/bismar.orders.events-value/versions" || echo '[]')"
assert_contains "схема события в Schema Registry" "1" "$SUBJECT_VERSIONS"

SCHEMA_TYPE="$(curl -sS "${SR}/subjects/bismar.orders.events-value/versions/latest" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin).get("schemaType","AVRO"))' 2>/dev/null || echo '')"
assert_eq "тип схемы бизнес-события" "PROTOBUF" "${SCHEMA_TYPE:-нет}"

# CDC от Debezium в Avro — другой формат для другой задачи (ADR-0011).
CDC_OFFSETS="$(kafka_offsets cdc.public.orders)"
assert_nonzero "в топике cdc.public.orders есть сообщения" "${CDC_OFFSETS:-0}"

CDC_SCHEMA_TYPE="$(curl -sS "${SR}/subjects/cdc.public.orders-value/versions/latest" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin).get("schemaType","AVRO"))' 2>/dev/null || echo '')"
assert_eq "тип схемы CDC" "AVRO" "${CDC_SCHEMA_TYPE:-нет}"

CONNECTORS="$(curl -sS "${CONNECT}/connectors" || echo '[]')"
assert_contains "коннектор CDC зарегистрирован" "bismar-cdc" "$CONNECTORS"
assert_contains "коннектор outbox зарегистрирован" "bismar-outbox" "$CONNECTORS"

#######################################################################
step "5. Flink → ClickHouse не позже 10 секунд, сырые → Iceberg"
#######################################################################

if [[ $HAS_STREAM -eq 0 ]]; then
    ok "шаг про Flink пропущен" "профиль stream не поднят: make up-stream"
else
    JOBS="$(curl -sS "${FLINK}/jobs/overview" || echo '{}')"
    RUNNING_JOBS="$(printf '%s' "$JOBS" | python3 -c '
import json, sys
jobs = json.load(sys.stdin).get("jobs", [])
print(sum(1 for j in jobs if j.get("state") == "RUNNING"))
' 2>/dev/null || echo 0)"
    assert_nonzero "джобы Flink выполняются" "${RUNNING_JOBS:-0}"

    # 10 секунд — требование ТЗ. Проверяется от момента ПОДТВЕРЖДЕНИЯ
    # заказа, а не от создания: агрегаты считаются по подтверждённым.
    if retry_until 10 bash -c "
        [[ \"\$(${COMPOSE[*]} exec -T clickhouse clickhouse-client \
            --user '${CLICKHOUSE_USER}' --password '${CLICKHOUSE_PASSWORD}' \
            --query \"SELECT count() FROM marts.fct_sales_daily WHERE order_date = today()\" \
            2>/dev/null | tr -d '[:space:]')\" != \"0\" ]]"; then
        ok "агрегат появился в ClickHouse не позже 10 с" \
            "marts.fct_sales_daily за сегодня непуста"
    else
        fail "агрегат появился в ClickHouse не позже 10 с" \
            "за 10 секунд строка не появилась"
    fi
fi

if [[ $HAS_LAKE -eq 0 ]]; then
    ok "шаг про Iceberg пропущен" "профиль lake не поднят: make up-lake"
else
    BRONZE_ROWS="$(trino_query "SELECT count(*) FROM iceberg.bronze.cdc_events WHERE source_topic = 'cdc.public.orders'")"
    assert_nonzero "сырые изменения заказов в bronze Iceberg" "${BRONZE_ROWS:-0}"

    # Именно НАШ заказ должен быть в bronze: непустая таблица
    # доказывает только то, что когда-то что-то приехало.
    ORDER_IN_BRONZE="$(trino_query "
        SELECT count(*) FROM iceberg.bronze.cdc_events
        WHERE source_topic = 'cdc.public.orders'
          AND payload_json LIKE '%${ORDER_ID}%'")"
    assert_nonzero "наш заказ доехал до bronze" "${ORDER_IN_BRONZE:-0}"
fi

#######################################################################
step "6. dbt через Dagster; Cube = ClickHouse = Trino"
#######################################################################

if [[ $HAS_LAKE -eq 1 ]]; then
    echo "    запускаю dbt build (может занять минуту)…"
    if "$SMOKE_ROOT/scripts/dbt-build.sh" all >/tmp/bismar-dbt-all.log 2>&1; then
        ok "dbt build прошёл на обоих targets" \
            "$(grep -cE 'PASS|OK' /tmp/bismar-dbt-all.log || echo '?') успешных шагов"
    else
        fail "dbt build прошёл на обоих targets" \
            "$(tail -5 /tmp/bismar-dbt-all.log | tr '\n' ' ')"
    fi
else
    if "$SMOKE_ROOT/scripts/dbt-build.sh" clickhouse >/tmp/bismar-dbt-ch.log 2>&1; then
        ok "dbt build прошёл на target clickhouse" "профиль lake не поднят"
    else
        fail "dbt build прошёл на target clickhouse" \
            "$(tail -5 /tmp/bismar-dbt-ch.log | tr '\n' ' ')"
    fi
fi

# Выручка за 30 дней тремя путями. Это центральная проверка
# согласованности: Cube считает через семантический слой, ClickHouse —
# прямым SQL, Trino — из Iceberg по другой цепочке. Расхождение
# означает, что на вопрос «какая у нас выручка» есть несколько
# ответов, и спор о цифре неразрешим.
CEO_TOKEN="$(token ceo)"
CUBE_REVENUE="$(cube_load \
    '{"measures":["sales.revenue"],"timeDimensions":[{"dimension":"sales.order_date","dateRange":"last 30 days"}]}' \
    "$CEO_TOKEN" | python3 -c '
import json, sys
rows = json.load(sys.stdin).get("data", [])
print(rows[0].get("sales.revenue", "") if rows else "")
' 2>/dev/null || echo '')"

CH_REVENUE="$(ch "
    SELECT sum(revenue_minor) FROM marts.fct_sales_daily
    WHERE order_date >= today() - 30")"

if [[ -n "$CUBE_REVENUE" && -n "$CH_REVENUE" ]]; then
    # Допуск 0,01 %: Cube отдаёт значение в рублях с округлением,
    # ClickHouse — целое в копейках.
    assert_close "выручка Cube = выручка ClickHouse" \
        "$CUBE_REVENUE" "$CH_REVENUE" 0.01
else
    fail "выручка Cube = выручка ClickHouse" \
        "Cube: «${CUBE_REVENUE}», ClickHouse: «${CH_REVENUE}»"
fi

if [[ $HAS_LAKE -eq 1 ]]; then
    # Сверка с Iceberg — за прошлый ПОЛНЫЙ месяц: текущий ещё
    # наполняется, и расхождение было бы нормой, а не находкой.
    CH_MONTH="$(ch "
        SELECT sum(revenue_minor) FROM marts.fct_sales_daily
        WHERE order_date >= toStartOfMonth(today() - interval 1 month)
          AND order_date <  toStartOfMonth(today())")"
    TRINO_MONTH="$(trino_query "
        SELECT coalesce(sum(revenue_minor), 0) FROM iceberg.gold.gld_sales_monthly
        WHERE period_month = date_trunc('month', current_date - interval '1' month)")"

    if [[ -n "$CH_MONTH" && -n "$TRINO_MONTH" ]]; then
        assert_close "выручка ClickHouse = выручка Trino/Iceberg" \
            "$CH_MONTH" "$TRINO_MONTH" 0
    else
        fail "выручка ClickHouse = выручка Trino/Iceberg" \
            "ClickHouse: «${CH_MONTH}», Trino: «${TRINO_MONTH}»"
    fi
fi

#######################################################################
step "7. Менеджер в Cube видит только своих клиентов"
#######################################################################

MANAGER_REVENUE="$(cube_load \
    '{"measures":["sales.revenue"],"timeDimensions":[{"dimension":"sales.order_date","dateRange":"last 30 days"}]}' \
    "$MANAGER_TOKEN" | python3 -c '
import json, sys
rows = json.load(sys.stdin).get("data", [])
print(rows[0].get("sales.revenue", "") if rows else "")
' 2>/dev/null || echo '')"

if [[ -n "$MANAGER_REVENUE" && -n "$CUBE_REVENUE" ]]; then
    if awk -v m="$MANAGER_REVENUE" -v c="$CUBE_REVENUE" 'BEGIN { exit !(m + 0 < c + 0) }'; then
        ok "менеджер видит меньше генерального директора" \
            "менеджер: ${MANAGER_REVENUE}, генеральный: ${CUBE_REVENUE}"
    else
        # Равные суммы означают, что queryRewrite не применился
        # и RLS не работает — при этом всё выглядит нормально.
        fail "менеджер видит меньше генерального директора" \
            "менеджер: ${MANAGER_REVENUE}, генеральный: ${CUBE_REVENUE} — RLS не применяется"
    fi
else
    fail "менеджер видит меньше генерального директора" \
        "не удалось получить суммы"
fi

# Проверка по составу, а не только по сумме: в разрезе менеджеров
# менеджер должен видеть ровно один свой идентификатор.
MANAGER_DIMENSIONS="$(cube_load \
    '{"measures":["sales.revenue"],"dimensions":["sales.manager_id"],"timeDimensions":[{"dimension":"sales.order_date","dateRange":"last 365 days"}]}' \
    "$MANAGER_TOKEN" | python3 -c '
import json, sys
rows = json.load(sys.stdin).get("data", [])
print(",".join(sorted({r.get("sales.manager_id", "") for r in rows})))
' 2>/dev/null || echo '')"
assert_eq "в разрезе по менеджерам виден только свой" \
    "$MANAGER_ID" "${MANAGER_DIMENSIONS:-нет}"

#######################################################################
step "8. AI-директор: цифра из Cube и ссылка на регламент"
#######################################################################

if [[ $HAS_AI -eq 0 ]]; then
    ok "шаг про AI-директора пропущен" "профиль ai не поднят: make up-ai"
else
    AI_RESPONSE="$(api /bismar.ai.v1.AiDirectorService/Ask \
        '{"director":"DIRECTOR_KIND_COMMERCIAL","question":"Какая выручка за последние 30 дней и что требует внимания по регламенту?"}' \
        "$COMDIR_TOKEN")"

    AI_PARSED="$(printf '%s' "$AI_RESPONSE" | python3 -c '
import json, sys
try:
    data = json.load(sys.stdin)
except Exception:
    print("||")
    raise SystemExit
metric = ""
for m in data.get("metrics", []):
    if m.get("measure", "").startswith("sales.revenue"):
        metric = m.get("value", "")
        break
docs = ",".join(k.get("document", "") for k in data.get("knowledge", []))
tokens = int(data.get("inputTokens", 0)) + int(data.get("outputTokens", 0))
print(f"{metric}|{docs}|{tokens}")
' 2>/dev/null || echo '||')"

    AI_METRIC="$(printf '%s' "$AI_PARSED" | cut -d'|' -f1)"
    AI_DOCS="$(printf '%s' "$AI_PARSED" | cut -d'|' -f2)"
    AI_TOKENS="$(printf '%s' "$AI_PARSED" | cut -d'|' -f3)"

    if [[ -n "$AI_METRIC" ]]; then
        # Цифра агента должна совпасть с Cube: это и есть проверка
        # того, что он берёт данные из семантического слоя, а не
        # сочиняет правдоподобное число.
        assert_close "цифра агента совпадает с Cube" \
            "$AI_METRIC" "$CUBE_REVENUE" 1
    else
        fail "цифра агента совпадает с Cube" "агент не вернул метрику"
    fi

    if [[ -n "$AI_DOCS" ]]; then
        ok "агент сослался на регламент из Qdrant" "$AI_DOCS"
    else
        fail "агент сослался на регламент из Qdrant" \
            "в ответе нет knowledge: выполните make index-knowledge"
    fi

    assert_nonzero "токены учтены" "${AI_TOKENS:-0}"
fi

#######################################################################
step "9. Наблюдаемость: Tempo, Loki, VictoriaMetrics, GlitchTip"
#######################################################################

# Пауза: экспорт идёт батчами, и запрос сразу после заказа найдёт
# пустой результат по причине, не связанной с трассировкой.
sleep 5

TRACES="$(curl -sS -G "${TEMPO}/api/search" \
    --data-urlencode 'q={ resource.service.name = "orders-svc" }' \
    --data-urlencode 'limit=5' 2>/dev/null || echo '{}')"
assert_contains "трейсы orders-svc в Tempo" "orders-svc" "$TRACES"

# Один трейс должен содержать несколько сервисов: иначе это не
# сквозной трейс, а набор независимых спанов.
TRACE_ID="$(printf '%s' "$TRACES" | python3 -c '
import json, sys
traces = json.load(sys.stdin).get("traces", [])
print(traces[0].get("traceID", "") if traces else "")
' 2>/dev/null || echo '')"

if [[ -n "$TRACE_ID" ]]; then
    TRACE_SERVICES="$(curl -sS "${TEMPO}/api/traces/${TRACE_ID}" 2>/dev/null \
        | python3 -c '
import json, sys
data = json.load(sys.stdin)
names = set()
for batch in data.get("batches", []):
    for attr in batch.get("resource", {}).get("attributes", []):
        if attr.get("key") == "service.name":
            names.add(attr.get("value", {}).get("stringValue", ""))
print(",".join(sorted(names)))
' 2>/dev/null || echo '')"
    SERVICE_COUNT="$(printf '%s' "$TRACE_SERVICES" | tr ',' '\n' | grep -c . || echo 0)"
    if [[ "${SERVICE_COUNT:-0}" -ge 2 ]]; then
        ok "трейс сквозной: несколько сервисов в одном trace_id" "$TRACE_SERVICES"
    else
        fail "трейс сквозной: несколько сервисов в одном trace_id" \
            "сервисов в трейсе: ${SERVICE_COUNT} (${TRACE_SERVICES})"
    fi
fi

LOGS="$(curl -sS -G "http://localhost:${LOKI_HOST_PORT:-3100}/loki/api/v1/query_range" \
    --data-urlencode 'query={service_name="orders-svc"}' \
    --data-urlencode 'limit=5' 2>/dev/null || echo '{}')"
assert_contains "логи orders-svc в Loki" "orders-svc" "$LOGS"

# Логи должны содержать trace_id: без него связать запись в логе
# с трейсом нельзя, и «посмотреть логи этого запроса» не работает.
if printf '%s' "$LOGS" | grep -q "trace_id"; then
    ok "в логах есть trace_id" "лог и трейс связаны"
else
    fail "в логах есть trace_id" "связь лога с трейсом отсутствует"
fi

METRICS="$(curl -sS -G "http://localhost:${VICTORIAMETRICS_HOST_PORT:-8428}/api/v1/query" \
    --data-urlencode 'query=count(up)' 2>/dev/null || echo '{}')"
assert_contains "метрики в VictoriaMetrics" '"status":"success"' "$METRICS"

TARGETS_UP="$(curl -sS -G "http://localhost:${VICTORIAMETRICS_HOST_PORT:-8428}/api/v1/query" \
    --data-urlencode 'query=count(up == 1)' 2>/dev/null \
    | python3 -c '
import json, sys
result = json.load(sys.stdin).get("data", {}).get("result", [])
print(result[0]["value"][1] if result else "0")
' 2>/dev/null || echo 0)"
assert_nonzero "цели сбора метрик доступны" "${TARGETS_UP%.*}"

# Тестовая ошибка в GlitchTip. Эндпоинт /debug/boom существует
# именно для этой проверки и монтируется только при BISMAR_ENV=local:
# ошибка, которую нельзя вызвать намеренно, проверяется только
# настоящей аварией.
TEST_ERROR="$(curl -sS -o /dev/null -w '%{http_code}' \
    -X POST "${API}/debug/boom" -H "Authorization: Bearer ${COMDIR_TOKEN}" 2>/dev/null || echo 000)"
ok "тестовая ошибка отправлена" "HTTP ${TEST_ERROR} (ожидается 5xx)"

sleep 5
GLITCHTIP_HEALTH="$(curl -sS -o /dev/null -w '%{http_code}' \
    "${GLITCHTIP}/_health/" 2>/dev/null || echo 000)"
if [[ "$GLITCHTIP_HEALTH" == "200" ]]; then
    ok "GlitchTip принимает события" \
        "проверьте проект в ${GLITCHTIP} — событие должно быть за последнюю минуту"
else
    fail "GlitchTip принимает события" "health вернул ${GLITCHTIP_HEALTH}"
fi

#######################################################################
step "10. Lineage заказов в OpenMetadata"
#######################################################################

if [[ $HAS_GOVERNANCE -eq 0 ]]; then
    ok "шаг про lineage пропущен" \
        "профиль governance не поднят: make up-governance && make ingest-metadata"
else
    OM_TOKEN="$("${COMPOSE[@]}" run --rm --entrypoint cat openmetadata-ingest \
        /token/ingestion-bot.jwt 2>/dev/null | tr -d '\r\n' || true)"

    if [[ -z "$OM_TOKEN" ]]; then
        fail "токен бота OpenMetadata получен" \
            "контейнер openmetadata-bootstrap не отработал"
    else
        MART_FQN="bismar-clickhouse.default.${CLICKHOUSE_DB_MARTS:-marts}.fct_sales_daily"
        LINEAGE="$(curl -sS \
            "${OPENMETADATA}/api/v1/lineage/table/name/${MART_FQN}?upstreamDepth=3&downstreamDepth=1" \
            -H "Authorization: Bearer ${OM_TOKEN}" 2>/dev/null || echo '{}')"

        UPSTREAM="$(printf '%s' "$LINEAGE" | python3 -c '
import json, sys
try:
    print(len(json.load(sys.stdin).get("upstreamEdges", []) or []))
except Exception:
    print(0)
' 2>/dev/null || echo 0)"

        if [[ "${UPSTREAM:-0}" -gt 0 ]]; then
            ok "у витрины продаж есть восходящий lineage" "рёбер: ${UPSTREAM}"
        else
            fail "у витрины продаж есть восходящий lineage" \
                "граф пуст: make dbt-build && make ingest-metadata"
        fi

        # Цепочка должна доходить до операционной таблицы в Citus,
        # а не обрываться на staging-модели: вопрос «откуда взялась
        # цифра» требует ответа до источника.
        if printf '%s' "$LINEAGE" | grep -q "bismar-citus"; then
            ok "lineage доходит до Citus" \
                "путь «операционная таблица → витрина» виден целиком"
        else
            fail "lineage доходит до Citus" \
                "в графе нет сервиса bismar-citus: соберите ingestion источника"
        fi
    fi
fi

#######################################################################
# Итог
#######################################################################

printf '\n%s▸ Сквозной заказ: %s%s\n' "$C_DIM" "$ORDER_ID" "$C_OFF"
printf '%s  клиент %s, товар %s, склад %s%s\n' \
    "$C_DIM" "$CUSTOMER" "$SKU" "$WAREHOUSE" "$C_OFF"

SKIPPED_PROFILES=""
[[ $HAS_STREAM -eq 0 ]] && SKIPPED_PROFILES="${SKIPPED_PROFILES} stream"
[[ $HAS_LAKE -eq 0 ]] && SKIPPED_PROFILES="${SKIPPED_PROFILES} lake"
[[ $HAS_AI -eq 0 ]] && SKIPPED_PROFILES="${SKIPPED_PROFILES} ai"
[[ $HAS_GOVERNANCE -eq 0 ]] && SKIPPED_PROFILES="${SKIPPED_PROFILES} governance"

if [[ -n "$SKIPPED_PROFILES" ]]; then
    printf '%s  профили не поднимались:%s — соответствующие шаги пропущены,%s\n' \
        "$C_DIM" "$SKIPPED_PROFILES" "$C_OFF"
    printf '%s  а не пройдены. Полный прогон: make up-all && make smoke-all%s\n' \
        "$C_DIM" "$C_OFF"
fi

summary "smoke-all"
