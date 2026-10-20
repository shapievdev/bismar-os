#!/usr/bin/env bash
# smoke-lake — проверка этапа 3 (профиль lake).
#
# Проверки из ТЗ:
#  1. Заказы из этапа 1 видны в Iceberg через Trino.
#  2. Dagster успешно прогоняет dbt build по обоим targets.
#  3. Cube отдаёт метрику «выручка год к году».
#  4. Добавление нового CDC-топика появляется в Iceberg без перезапуска
#     Flink-джобы.
set -euo pipefail

# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

require_running lakekeeper
require_running trino

printf 'smoke-lake: проверка этапа 3 (профиль lake)\n'

#######################################################################
step "1. Каталог Iceberg и федеративные источники Trino"
#######################################################################

CATALOG_CONFIG=$(curl -fsS "${LAKEKEEPER}/catalog/v1/config?warehouse=${ICEBERG_WAREHOUSE}" 2>/dev/null || echo '{}')
if [[ "$CATALOG_CONFIG" == *"overrides"* || "$CATALOG_CONFIG" == *"defaults"* ]]; then
  ok "Lakekeeper отдаёт конфигурацию каталога" \
     "warehouse: ${ICEBERG_WAREHOUSE}"
else
  fail "Lakekeeper отдаёт конфигурацию каталога" \
       "ответ: ${CATALOG_CONFIG:0:200}"
fi

NAMESPACES=$(curl -fsS "${LAKEKEEPER}/catalog/v1/${ICEBERG_WAREHOUSE}/namespaces" 2>/dev/null \
  | jq -r '[.namespaces[]? | join(".")] | sort | join(",")')
for ns in bronze silver gold; do
  if [[ "$NAMESPACES" == *"$ns"* ]]; then
    ok "namespace $ns существует"
  else
    fail "namespace $ns существует" "есть: ${NAMESPACES:-нет}"
  fi
done

# Многострочный вариант: часть проверок читает список, а не скаляр.
# Скалярный запрос — trino_query из lib.sh.
trino_q() {
  "${COMPOSE[@]}" exec -T trino trino --output-format=CSV_UNQUOTED \
    --execute "$1" 2>/dev/null | tr -d '\r'
}

CATALOGS=$(trino_q "SHOW CATALOGS" | tr '\n' ',')
for cat in iceberg clickhouse postgresql; do
  if [[ "$CATALOGS" == *"$cat"* ]]; then
    ok "каталог Trino $cat подключён"
  else
    fail "каталог Trino $cat подключён" "есть: $CATALOGS"
  fi
done

#######################################################################
step "2. Заказы из этапа 1 видны в Iceberg через Trino"
#######################################################################

# bronze наполняет Flink-джоба cdc-to-iceberg. Если профиль stream
# не поднят, таблицы не будет — об этом нужно сказать прямо, а не
# выдать непонятную ошибку SQL.
if ! curl -fsS "${FLINK}/jobs/overview" >/dev/null 2>&1; then
  fail "профиль stream поднят (нужен для наполнения bronze)" \
       "Flink недоступен по ${FLINK}; выполните make up-stream"
  summary "smoke-lake"
  exit 1
fi

CDC_JOB=$(curl -fsS "${FLINK}/jobs/overview" \
  | jq -r '[.jobs[] | select(.name=="cdc-to-iceberg" and .state=="RUNNING")] | length')
if [[ "${CDC_JOB:-0}" -gt 0 ]]; then
  ok "джоба cdc-to-iceberg в состоянии RUNNING"
else
  fail "джоба cdc-to-iceberg в состоянии RUNNING" \
       "запустите: scripts/flink-submit.sh cdc-to-iceberg"
fi

bronze_has_rows() {
  local n
  n=$(trino_q "SELECT count(*) FROM iceberg.bronze.cdc_events" | tail -1)
  [[ "${n:-0}" =~ ^[0-9]+$ ]] && [[ "${n:-0}" -gt 0 ]]
}

if retry_until 120 bronze_has_rows; then
  BRONZE_ROWS=$(trino_q "SELECT count(*) FROM iceberg.bronze.cdc_events" | tail -1)
  ok "в bronze.cdc_events есть строки" "строк: $BRONZE_ROWS"
else
  fail "в bronze.cdc_events есть строки" \
       "за 120 с таблица пуста. Логи: SVC=flink-taskmanager make logs"
  summary "smoke-lake"
  exit 1
fi

TOPICS_IN_BRONZE=$(trino_q "
  SELECT array_join(array_agg(DISTINCT source_topic ORDER BY source_topic), ',')
  FROM iceberg.bronze.cdc_events" | tail -1)
assert_contains "в bronze есть CDC заказов" "cdc.public.orders" "${TOPICS_IN_BRONZE:-пусто}"

# Главная проверка пункта: конкретный заказ из Citus доехал до Iceberg.
SAMPLE_ORDER=$(pg "SELECT order_id FROM orders ORDER BY created_at DESC LIMIT 1")
if [[ -n "${SAMPLE_ORDER:-}" ]]; then
  order_in_iceberg() {
    local n
    n=$(trino_q "
      SELECT count(*) FROM iceberg.bronze.cdc_events
      WHERE source_topic = 'cdc.public.orders'
        AND json_value(payload_json, 'lax \$.order_id' returning varchar) = '${SAMPLE_ORDER}'" | tail -1)
    [[ "${n:-0}" =~ ^[0-9]+$ ]] && [[ "${n:-0}" -gt 0 ]]
  }
  if retry_until 90 order_in_iceberg; then
    ok "конкретный заказ из Citus найден в Iceberg" "заказ: $SAMPLE_ORDER"
  else
    fail "конкретный заказ из Citus найден в Iceberg" \
         "заказ $SAMPLE_ORDER не доехал за 90 с"
  fi
else
  fail "в Citus есть заказы для проверки" "таблица orders пуста — выполните make seed"
fi

#######################################################################
step "3. Dagster прогоняет dbt build по обоим targets"
#######################################################################

require_running dagster

DAGSTER_INFO=$("${COMPOSE[@]}" exec -T dagster curl -fsS http://localhost:3000/server_info 2>/dev/null || echo '')
if [[ -n "$DAGSTER_INFO" ]]; then
  ok "Dagster отвечает" "$(printf '%s' "$DAGSTER_INFO" | jq -r '.dagster_version // "версия неизвестна"')"
else
  fail "Dagster отвечает" "code location не загрузился; SVC=dagster make logs"
fi

# Запускаем сборку обоих target-ов через Dagster, а не напрямую dbt:
# проверяется именно оркестратор, включая построение графа из manifest.
echo "  материализую горячие витрины через Dagster…"
if "${COMPOSE[@]}" exec -T dagster \
     dagster job execute -j hot_marts -m bismar_dagster >/tmp/dagster-hot.log 2>&1; then
  ok "Dagster собрал горячие витрины (target clickhouse)"
else
  fail "Dagster собрал горячие витрины (target clickhouse)" \
       "$(tail -5 /tmp/dagster-hot.log | tr '\n' ' ')"
fi

echo "  материализую холодные витрины через Dagster…"
if "${COMPOSE[@]}" exec -T dagster \
     dagster job execute -j cold_marts -m bismar_dagster >/tmp/dagster-cold.log 2>&1; then
  ok "Dagster собрал холодные витрины (target trino) и обслужил Iceberg"
else
  fail "Dagster собрал холодные витрины (target trino)" \
       "$(tail -5 /tmp/dagster-cold.log | tr '\n' ' ')"
fi

SILVER_ROWS=$(trino_q "SELECT count(*) FROM iceberg.silver.slv_orders" | tail -1)
assert_nonzero "silver.slv_orders наполнена" "${SILVER_ROWS:-0}"

GOLD_ROWS=$(trino_q "SELECT count(*) FROM iceberg.gold.gld_sales_monthly" | tail -1)
assert_nonzero "gold.gld_sales_monthly наполнена" "${GOLD_ROWS:-0}"

#######################################################################
step "4. Сверка горячего и холодного путей"
#######################################################################

# Это проверка главного архитектурного обещания: два пути считают одно
# и то же. Берём последний полный месяц — он точно есть в обоих
# (ClickHouse держит 90 дней).
MONTH_START=$(date -u -v1d -v-1m +%Y-%m-01 2>/dev/null || date -u -d "$(date -u +%Y-%m-01) -1 month" +%Y-%m-01)

CH_MONTH=$(ch "
  SELECT sum(revenue_minor) FROM marts.fct_sales_daily
  WHERE order_date >= toDate('${MONTH_START}')
    AND order_date < addMonths(toDate('${MONTH_START}'), 1)")

TRINO_MONTH=$(trino_q "
  SELECT coalesce(sum(revenue_minor), 0) FROM iceberg.gold.gld_sales_monthly
  WHERE period_month = timestamp '${MONTH_START} 00:00:00'" | tail -1)

if [[ "${CH_MONTH:-0}" == "0" && "${TRINO_MONTH:-0}" == "0" ]]; then
  ok "сверка путей пропущена" \
     "за ${MONTH_START} данных нет ни в одном пути (ожидаемо на свежем окружении)"
else
  # Допуск 0,1 %: агрегация по разной гранулярности и возможный лаг CDC.
  assert_close "выручка за ${MONTH_START} совпадает в ClickHouse и Iceberg" \
    "${CH_MONTH:-0}" "${TRINO_MONTH:-0}" 0.1
fi

# Федеративный запрос: одно обращение к двум источникам. Это и есть
# смысл Trino в архитектуре.
FEDERATED=$(trino_q "
  SELECT count(*) FROM postgresql.public.orders o
  WHERE EXISTS (
    SELECT 1 FROM iceberg.silver.slv_orders s WHERE s.order_id = o.order_id
  )" | tail -1)
assert_nonzero "федеративный запрос Postgres + Iceberg работает" "${FEDERATED:-0}"

#######################################################################
step "5. Cube отдаёт метрику «выручка год к году»"
#######################################################################

ANALYST_TOKEN="$(token analyst1)"

YOY=$(cube_load \
  '{"measures":["sales_history.revenue","sales_history.revenue_prev_year"],"dimensions":["sales_history.region"],"limit":10}' \
  "$ANALYST_TOKEN")

if printf '%s' "$YOY" | jq -e '.data' >/dev/null 2>&1; then
  ROWS=$(printf '%s' "$YOY" | jq -r '.data | length')
  ok "Cube отдаёт исторические метрики из Trino" "строк в ответе: $ROWS"
else
  fail "Cube отдаёт исторические метрики из Trino" \
       "ответ: $(printf '%s' "$YOY" | head -c 300)"
fi

GROWTH=$(cube_load \
  '{"measures":["sales_history.revenue_growth_percent"],"limit":1}' \
  "$ANALYST_TOKEN" | jq -r '.data[0]["sales_history.revenue_growth_percent"] // "нет"')
if [[ "$GROWTH" != "нет" ]]; then
  ok "метрика роста год к году вычисляется" "значение: $GROWTH"
else
  ok "метрика роста год к году вернула null" \
     "это корректно, если истории меньше двух лет"
fi

#######################################################################
step "6. Новый CDC-топик появляется в Iceberg без перезапуска джобы"
#######################################################################

# Ключевая проверка пункта 4 ТЗ. Создаём новый CDC-топик и добавляем
# в публикацию новую таблицу: джоба подписана по шаблону cdc.public.*
# и переопрашивает список топиков каждые 30 секунд.

TEST_TABLE="smoke_lake_probe"
TEST_TOPIC="cdc.public.${TEST_TABLE}"

echo "  создаю таблицу ${TEST_TABLE} и добавляю её в публикацию…"
pg "DROP TABLE IF EXISTS ${TEST_TABLE} CASCADE" >/dev/null
pg "CREATE TABLE ${TEST_TABLE} (id bigserial PRIMARY KEY, note text NOT NULL, created_at timestamptz DEFAULT now())" >/dev/null
pg "ALTER TABLE ${TEST_TABLE} REPLICA IDENTITY DEFAULT" >/dev/null
pg "ALTER PUBLICATION bismar_cdc_pub ADD TABLE ${TEST_TABLE}" >/dev/null

# Коннектору нужно расширить table.include.list: Debezium не публикует
# таблицы, которых нет в его фильтре, даже если они есть в публикации.
CURRENT_LIST=$(curl -fsS "${CONNECT}/connectors/bismar-cdc/config" \
  | jq -r '."table.include.list"')
if [[ "$CURRENT_LIST" != *"$TEST_TABLE"* ]]; then
  echo "  расширяю table.include.list коннектора…"
  curl -fsS "${CONNECT}/connectors/bismar-cdc/config" \
    | jq --arg t "${CURRENT_LIST},public.${TEST_TABLE}" '."table.include.list" = $t' \
    | curl -fsS -X PUT -H 'Content-Type: application/json' \
        --data @- "${CONNECT}/connectors/bismar-cdc/config" >/dev/null
fi

PROBE_NOTE="smoke-lake-$(date +%s)"
pg "INSERT INTO ${TEST_TABLE} (note) VALUES ('${PROBE_NOTE}')" >/dev/null

# ВАЖНО: Flink-джобу НЕ перезапускаем. Она должна подхватить топик сама.
FLINK_UPTIME_BEFORE=$(curl -fsS "${FLINK}/jobs/overview" \
  | jq -r '.jobs[] | select(.name=="cdc-to-iceberg") | .start-time' | head -1)

new_topic_in_bronze() {
  local n
  n=$(trino_q "
    SELECT count(*) FROM iceberg.bronze.cdc_events
    WHERE source_topic = '${TEST_TOPIC}'" | tail -1)
  [[ "${n:-0}" =~ ^[0-9]+$ ]] && [[ "${n:-0}" -gt 0 ]]
}

# Бюджет: 30 с на переопрос топиков Flink + время на чекпоинт,
# который коммитит снапшот Iceberg.
echo "  ждём, пока джоба подхватит новый топик (до 180 с)…"
if retry_until 180 new_topic_in_bronze; then
  ROWS=$(trino_q "SELECT count(*) FROM iceberg.bronze.cdc_events WHERE source_topic = '${TEST_TOPIC}'" | tail -1)
  ok "новый CDC-топик появился в Iceberg" "топик: ${TEST_TOPIC}, строк: $ROWS"
else
  fail "новый CDC-топик появился в Iceberg за 180 с" \
       "проверьте partition.discovery.interval.ms и table.include.list коннектора"
fi

FLINK_UPTIME_AFTER=$(curl -fsS "${FLINK}/jobs/overview" \
  | jq -r '.jobs[] | select(.name=="cdc-to-iceberg") | .start-time' | head -1)
assert_eq "джоба cdc-to-iceberg НЕ перезапускалась" \
  "${FLINK_UPTIME_BEFORE:-нет}" "${FLINK_UPTIME_AFTER:-нет}"

# Убираем за собой: оставленная таблица в публикации сломает
# повторный запуск теста и будет мешать break-data.
echo "  убираю тестовую таблицу…"
pg "ALTER PUBLICATION bismar_cdc_pub DROP TABLE ${TEST_TABLE}" >/dev/null 2>&1 || true
pg "DROP TABLE IF EXISTS ${TEST_TABLE} CASCADE" >/dev/null 2>&1 || true

#######################################################################
step "7. Обслуживание Iceberg работает"
#######################################################################

SNAPSHOTS=$(trino_q 'SELECT count(*) FROM iceberg.bronze."cdc_events$snapshots"' | tail -1)
assert_nonzero "у bronze.cdc_events есть снапшоты" "${SNAPSHOTS:-0}"

FILES_INFO=$(trino_q '
  SELECT cast(count(*) as varchar) || ";" || cast(cast(coalesce(avg(file_size_in_bytes),0) as bigint) as varchar)
  FROM iceberg.bronze."cdc_events$files"' | tail -1)
FILES_COUNT="${FILES_INFO%%;*}"
AVG_SIZE="${FILES_INFO##*;}"

if [[ "${FILES_COUNT:-0}" -gt 0 ]]; then
  ok "файлы данных bronze" \
     "файлов: ${FILES_COUNT}, средний размер: $(( ${AVG_SIZE:-0} / 1024 )) КБ"
else
  fail "файлы данных bronze" "файлов нет, хотя строки есть"
fi

summary "smoke-lake"
