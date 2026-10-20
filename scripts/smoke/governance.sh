#!/usr/bin/env bash
# smoke-governance — проверка этапа 6 (профиль governance).
#
# Проверяет не «OpenMetadata запустилась», а что управление данными
# СВЯЗАНО с самими данными:
#
#  1. каталог отвечает и знает свою версию
#  2. домены, команды и классификации созданы из catalog.yaml
#  3. в каталоге есть сущности из всех поднятых источников
#  4. у витрины продаж есть lineage от операционных таблиц — то есть
#     dbt-артефакты действительно привязались к таблицам
#  5. у критичных таблиц есть домен, владелец и тег критичности
#  6. тесты dbt приехали в каталог как test cases
#  7. контракты данных выполняются на целых данных
#  8. после break-data контракт ПАДАЕТ — и падает там, где должен
#  9. то же нарушение видят dbt-тест и Flink-алерт
# 10. после restore-data всё снова зелёное
#
# Пункт 8 — главный. Контракт, который никогда не падал, не проверен:
# неизвестно, ловит он что-нибудь или просто всегда зелёный.
set -euo pipefail

# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

require_running openmetadata
require_running opensearch

# Проверку порчей можно отключить: она меняет данные, и в чужом
# окружении это может быть неуместно.
BREAK_DATA="${SMOKE_BREAK_DATA:-1}"

# Токен бота читается ОДИН раз: каждый вызов `compose run` поднимает
# контейнер, а запросов к каталогу здесь несколько десятков.
OM_TOKEN="$("${COMPOSE[@]}" run --rm --entrypoint cat openmetadata-ingest \
    /token/ingestion-bot.jwt 2>/dev/null | tr -d '\r\n' || true)"

if [[ -z "$OM_TOKEN" ]]; then
    echo "smoke-governance: нет токена бота (/token/ingestion-bot.jwt)." >&2
    echo "Контейнер openmetadata-bootstrap не отработал — смотрите его логи:" >&2
    echo "  SVC=openmetadata-bootstrap make logs" >&2
    exit 1
fi

# Запросы к каталогу идут токеном бота: тем же, которым работает
# ingestion. Если он не годится, значит ingestion тоже не работал.
om() {
    curl -sS "${OPENMETADATA}/api$1" -H "Authorization: Bearer ${OM_TOKEN}"
}

jqp() {
    # python вместо jq: jq есть не везде, python есть в каждом образе,
    # который уже используется в репозитории.
    python3 -c "$1" 2>/dev/null || echo ''
}

printf 'smoke-governance: проверка этапа 6 (профиль governance)\n'

#######################################################################
step "1. Каталог отвечает"
#######################################################################

HEALTH="$(curl -sS -o /dev/null -w '%{http_code}' \
    "${OPENMETADATA_ADMIN}/healthcheck" || echo 000)"
assert_eq "healthcheck OpenMetadata" "200" "$HEALTH"

VERSION_JSON="$(om /v1/system/version || echo '{}')"
CATALOG_VERSION="$(printf '%s' "$VERSION_JSON" | jqp '
import json, sys
print(json.load(sys.stdin).get("version", ""))
')"
if [[ -n "$CATALOG_VERSION" ]]; then
    ok "версия каталога" "$CATALOG_VERSION"
else
    fail "версия каталога" "ответ: ${VERSION_JSON:0:200}"
fi

OS_HEALTH="$(curl -sS "http://localhost:${OPENSEARCH_HOST_PORT:-9201}/_cluster/health" \
    | jqp 'import json,sys; print(json.load(sys.stdin).get("status",""))')"
if [[ "$OS_HEALTH" == "green" || "$OS_HEALTH" == "yellow" ]]; then
    # yellow нормально: один узел, реплики не размещены. Это не
    # деградация, а единственное возможное состояние single-node.
    ok "OpenSearch отвечает" "status=${OS_HEALTH} (yellow на одном узле — норма)"
else
    fail "OpenSearch отвечает" "status=${OS_HEALTH:-нет ответа}"
fi

#######################################################################
step "2. Домены, команды и классификации"
#######################################################################

for domain in commerce logistics finance; do
    FOUND="$(om "/v1/domains/name/${domain}" | jqp '
import json, sys
print(json.load(sys.stdin).get("name", ""))
')"
    assert_eq "домен ${domain} создан" "$domain" "${FOUND:-отсутствует}"
done

for team in data-platform commerce-team logistics-team finance-team; do
    FOUND="$(om "/v1/teams/name/${team}" | jqp '
import json, sys
print(json.load(sys.stdin).get("name", ""))
')"
    assert_eq "команда ${team} создана" "$team" "${FOUND:-отсутствует}"
done

TAGS="$(om "/v1/tags?parent=BismarCriticality&limit=50" | jqp '
import json, sys
data = json.load(sys.stdin).get("data", [])
print(len(data))
')"
assert_nonzero "теги классификации BismarCriticality" "${TAGS:-0}"

#######################################################################
step "3. Сущности из источников"
#######################################################################

SERVICES_JSON="$(om "/v1/services/databaseServices?limit=50")"
SERVICE_NAMES="$(printf '%s' "$SERVICES_JSON" | jqp '
import json, sys
data = json.load(sys.stdin).get("data", [])
print(",".join(sorted(s.get("name", "") for s in data)))
')"
ok "сервисы БД в каталоге" "${SERVICE_NAMES:-нет}"

assert_contains "Citus собран в каталог" "bismar-citus" "$SERVICE_NAMES"
assert_contains "ClickHouse собран в каталог" "bismar-clickhouse" "$SERVICE_NAMES"

TABLE_COUNT="$(om "/v1/tables?limit=1" | jqp '
import json, sys
print(json.load(sys.stdin).get("paging", {}).get("total", 0))
')"
assert_nonzero "таблиц в каталоге" "${TABLE_COUNT:-0}"

TOPICS="$(om "/v1/topics?limit=1" | jqp '
import json, sys
print(json.load(sys.stdin).get("paging", {}).get("total", 0))
')"
if [[ "${TOPICS:-0}" -gt 0 ]]; then
    ok "топики Kafka со схемами в каталоге" "${TOPICS} шт."
else
    fail "топики Kafka со схемами в каталоге" \
        "ноль: выполните make ingest-metadata"
fi

#######################################################################
step "4. Lineage витрины продаж"
#######################################################################

# Витрина должна быть связана с операционными таблицами. Это и есть
# проверка того, что dbt-артефакты привязались: без них граф пуст,
# причём ingestion завершается без единой ошибки.
MART_FQN="bismar-clickhouse.default.${CLICKHOUSE_DB_MARTS:-marts}.fct_sales_daily"
LINEAGE="$(om "/v1/lineage/table/name/${MART_FQN}?upstreamDepth=3&downstreamDepth=1")"
UPSTREAM="$(printf '%s' "$LINEAGE" | jqp '
import json, sys
data = json.load(sys.stdin)
edges = data.get("upstreamEdges", []) or []
print(len(edges))
')"
if [[ "${UPSTREAM:-0}" -gt 0 ]]; then
    ok "у fct_sales_daily есть восходящий lineage" "рёбер: ${UPSTREAM}"
else
    fail "у fct_sales_daily есть восходящий lineage" \
        "граф пуст: нет dbt-артефактов? make dbt-build && make ingest-metadata"
fi

#######################################################################
step "5. Домен, владелец и критичность у витрины"
#######################################################################

MART_ENTITY="$(om "/v1/tables/name/${MART_FQN}?fields=domains,owners,tags")"
MART_META="$(printf '%s' "$MART_ENTITY" | jqp '
import json, sys
t = json.load(sys.stdin)
domains = [d.get("name", "") for d in (t.get("domains") or [])]
owners = [o.get("name", "") for o in (t.get("owners") or [])]
tags = [g.get("tagFQN", "") for g in (t.get("tags") or [])]
print("|".join([",".join(domains), ",".join(owners), ",".join(tags)]))
')"
MART_DOMAIN="${MART_META%%|*}"
MART_REST="${MART_META#*|}"
MART_OWNER="${MART_REST%%|*}"
MART_TAGS="${MART_REST#*|}"

assert_contains "у витрины продаж домен commerce" "commerce" "${MART_DOMAIN:-нет}"
if [[ -n "$MART_OWNER" ]]; then
    ok "у витрины продаж есть владелец" "$MART_OWNER"
else
    fail "у витрины продаж есть владелец" "владелец не назначен"
fi
assert_contains "у витрины продаж тег критичности" "BismarCriticality" "${MART_TAGS:-нет}"

#######################################################################
step "6. Тесты dbt в каталоге"
#######################################################################

TEST_CASES="$(om "/v1/dataQuality/testCases?limit=1&fields=testDefinition" | jqp '
import json, sys
print(json.load(sys.stdin).get("paging", {}).get("total", 0))
')"
if [[ "${TEST_CASES:-0}" -gt 0 ]]; then
    # Те же 57 тестов, что гоняет CI, а не второй независимый набор:
    # иначе «качество данных» в каталоге и в CI означали бы разное.
    ok "тесты dbt приехали как test cases" "${TEST_CASES} шт."
else
    fail "тесты dbt приехали как test cases" \
        "ноль: нет /dbt/target/run_results.json? make dbt-build"
fi

#######################################################################
step "7. Контракты данных на целых данных"
#######################################################################

if "${COMPOSE[@]}" run --rm contracts-check > /tmp/bismar-contracts-clean.log 2>&1; then
    PASSED="$(grep -c '✔' /tmp/bismar-contracts-clean.log || echo 0)"
    ok "все контракты выполняются" "пройдено правил: ${PASSED}"
else
    CODE=$?
    fail "все контракты выполняются" \
        "код ${CODE}; последние строки: $(tail -5 /tmp/bismar-contracts-clean.log | tr '\n' ' ')"
fi

#######################################################################
step "8. Контракт ловит реальное нарушение"
#######################################################################

if [[ "$BREAK_DATA" != "1" ]]; then
    ok "проверка порчей пропущена" "SMOKE_BREAK_DATA=0"
else
    echo "    портим данные (scripts/break-data.sh)…"
    if ! "$SMOKE_ROOT/scripts/break-data.sh" > /tmp/bismar-break.log 2>&1; then
        fail "break-data выполнился" "$(tail -3 /tmp/bismar-break.log | tr '\n' ' ')"
    else
        ok "break-data выполнился" \
            "испорчено три места: остаток, сумма заказа, количество в позиции"

        # Контракт ДОЛЖЕН упасть. Зелёный результат здесь означает,
        # что проверки ничего не проверяют.
        set +e
        "${COMPOSE[@]}" run --rm contracts-check > /tmp/bismar-contracts-broken.log 2>&1
        BROKEN_CODE=$?
        set -e

        if [[ "$BROKEN_CODE" == "1" ]]; then
            ok "контракт упал на испорченных данных" "код выхода 1"
        else
            fail "контракт упал на испорченных данных" \
                "код ${BROKEN_CODE}, ожидался 1 — проверки не ловят нарушение"
        fi

        VIOLATIONS="$(grep -A 100 'НАРУШЕНО' /tmp/bismar-contracts-broken.log || true)"
        assert_contains "нарушен контракт остатков" "bismar-stock-v1" "$VIOLATIONS"
        assert_contains "нарушен контракт заказов" "bismar-orders-v1" "$VIOLATIONS"

        #############################################################
        step "9. То же нарушение видят dbt и Flink"
        #############################################################

        # Отрицательный остаток доезжает по CDC до ClickHouse,
        # а Flink отправляет алерт. Проверяем оба пути.
        if retry_until 60 bash -c "
            [[ \"\$(${COMPOSE[*]} exec -T clickhouse clickhouse-client \
                --user '${CLICKHOUSE_USER}' --password '${CLICKHOUSE_PASSWORD}' \
                --query 'SELECT count() FROM marts.fct_stock_current FINAL WHERE available < 0' \
                2>/dev/null | tr -d '[:space:]')\" != \"0\" ]]"; then
            ok "отрицательный остаток доехал до витрины ClickHouse" \
                "CDC → ClickHouse работает на испорченных данных так же, как на целых"
        else
            fail "отрицательный остаток доехал до витрины ClickHouse" \
                "за 60 с строка не появилась"
        fi

        if "${COMPOSE[@]}" ps --services --filter status=running 2>/dev/null \
                | grep -qx flink-jobmanager; then
            ALERTS="$(kafka_messages bismar.alerts 5 25000)"
            assert_contains "Flink прислал алерт об отрицательном остатке" \
                "negative_stock" "$ALERTS"
        else
            ok "проверка Flink-алерта пропущена" \
                "профиль stream не поднят; алерты проверяются в smoke-stream"
        fi

        #############################################################
        step "10. Восстановление"
        #############################################################

        if "$SMOKE_ROOT/scripts/break-data.sh" --restore > /tmp/bismar-restore.log 2>&1; then
            ok "данные восстановлены" "значения вернулись из бэкапа"
        else
            fail "данные восстановлены" "$(tail -3 /tmp/bismar-restore.log | tr '\n' ' ')"
        fi

        if retry_until 90 bash -c "
            ${COMPOSE[*]} run --rm contracts-check >/dev/null 2>&1"; then
            ok "контракты снова зелёные" "нарушения устранены после восстановления"
        else
            fail "контракты снова зелёные" \
                "см. docker compose run --rm contracts-check"
        fi
    fi
fi

summary "smoke-governance"
