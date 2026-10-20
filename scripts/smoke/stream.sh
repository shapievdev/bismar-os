#!/usr/bin/env bash
# smoke-stream — проверка этапа 2 (профиль stream).
#
# Проверки из ТЗ:
#  1. Аномалия из сценария loadgen появляется в alerts.stock и на дашборде
#     не позже чем через 10 секунд.
#  2. Перезапуск TaskManager под нагрузкой не создаёт дублей в витрине
#     (сверка счётчиков).
#
# Плюс то, без чего первые два пункта ничего не значат:
#  — джобы действительно в состоянии RUNNING;
#  — чекпоинты проходят (иначе exactly-once не из чего выводить);
#  — оконные агрегаты попадают в marts.sales_1m.
set -euo pipefail

# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

require_running flink-jobmanager
require_running flink-taskmanager

printf 'smoke-stream: проверка этапа 2 (профиль stream)\n'

#######################################################################
step "1. Джобы Flink запущены и считают чекпоинты"
#######################################################################

OVERVIEW=$(curl -fsS "${FLINK_UI}/jobs/overview" 2>/dev/null || echo '{}')
RUNNING=$(printf '%s' "$OVERVIEW" | jq -r '[.jobs[] | select(.state=="RUNNING") | .name] | sort | join(",")')

for job in sales-aggregates order-enrichment stock-anomalies; do
  if [[ "$RUNNING" == *"$job"* ]]; then
    ok "джоба $job в состоянии RUNNING"
  else
    fail "джоба $job в состоянии RUNNING" "запущены: ${RUNNING:-нет}"
  fi
done

TM_COUNT=$(curl -fsS "${FLINK_UI}/overview" | jq -r '.taskmanagers // 0')
assert_nonzero "TaskManager зарегистрирован в JobManager" "$TM_COUNT"

SLOTS_TOTAL=$(curl -fsS "${FLINK_UI}/overview" | jq -r '."slots-total" // 0')
assert_nonzero "в кластере есть слоты задач" "$SLOTS_TOTAL"

# Чекпоинты — основа exactly-once. Если их ноль, всё остальное в этом
# тесте можно не проверять: при любом сбое данные посчитаются заново.
checkpoint_completed() {
  local jid total
  jid=$(printf '%s' "$OVERVIEW" | jq -r '.jobs[] | select(.name=="stock-anomalies") | .jid' | head -1)
  [[ -z "$jid" ]] && return 1
  total=$(curl -fsS "${FLINK_UI}/jobs/${jid}/checkpoints" \
    | jq -r '.counts.completed // 0')
  [[ "${total:-0}" -gt 0 ]]
}

if retry_until 90 checkpoint_completed; then
  JID=$(printf '%s' "$OVERVIEW" | jq -r '.jobs[] | select(.name=="stock-anomalies") | .jid' | head -1)
  CP=$(curl -fsS "${FLINK_UI}/jobs/${JID}/checkpoints")
  ok "чекпоинты проходят" \
     "завершено: $(printf '%s' "$CP" | jq -r '.counts.completed'), \
неудачно: $(printf '%s' "$CP" | jq -r '.counts.failed')"

  CP_FAILED=$(printf '%s' "$CP" | jq -r '.counts.failed // 0')
  assert_eq "неудавшихся чекпоинтов нет" "0" "$CP_FAILED"
else
  fail "чекпоинты проходят" \
       "за 90 с ни один чекпоинт не завершился; проверьте доступность S3 (SeaweedFS)"
fi

#######################################################################
step "2. Аномалия доезжает до alerts.stock не позже 10 секунд"
#######################################################################

ALERTS_BEFORE=$(kafka_offsets alerts.stock)
CH_ALERTS_BEFORE=$(ch "SELECT count() FROM raw.stock_alerts")
ok "исходное состояние зафиксировано" \
   "в топике alerts.stock: ${ALERTS_BEFORE:-0}, в ClickHouse: ${CH_ALERTS_BEFORE:-0}"

# Сценарий stock-drop концентрирует крупные заказы на нескольких SKU:
# остаток по ним падает резко внутри одного окна, и джоба stock-anomalies
# обязана это заметить.
echo "  запускаю loadgen в сценарии stock-drop…"
"${COMPOSE[@]}" run --rm \
  -e LOADGEN_SCENARIO=stock-drop \
  -e LOADGEN_RPS=5 \
  -e LOADGEN_DURATION=15s \
  loadgen >/dev/null 2>&1 || true

START_TS=$(date +%s)

alert_arrived() {
  local now
  now=$(kafka_offsets alerts.stock)
  [[ "${now:-0}" -gt "${ALERTS_BEFORE:-0}" ]]
}

# Бюджет 10 секунд из ТЗ отсчитывается от момента, когда аномальные
# изменения остатка уже произошли, то есть после завершения loadgen.
if retry_until 10 alert_arrived; then
  ok "аномалия появилась в топике alerts.stock" \
     "за $(( $(date +%s) - START_TS )) с (бюджет 10 с), \
offset: $(kafka_offsets alerts.stock)"
else
  fail "аномалия появилась в топике alerts.stock за 10 с" \
       "offset не изменился: ${ALERTS_BEFORE:-0}. Смотрите SVC=flink-taskmanager make logs"
fi

alert_in_clickhouse() {
  local now
  now=$(ch "SELECT count() FROM raw.stock_alerts")
  [[ "${now:-0}" -gt "${CH_ALERTS_BEFORE:-0}" ]]
}

if retry_until 10 alert_in_clickhouse; then
  ok "аномалия доехала до ClickHouse (данные дашборда)" \
     "строк в raw.stock_alerts: $(ch "SELECT count() FROM raw.stock_alerts")"
else
  fail "аномалия доехала до ClickHouse за 10 с" \
       "raw.stock_alerts не изменилась: ${CH_ALERTS_BEFORE:-0}"
fi

KINDS=$(ch "SELECT arrayStringConcat(groupUniqArray(kind), ',') FROM raw.stock_alerts")
if [[ -n "${KINDS:-}" ]]; then
  ok "виды обнаруженных аномалий" "$KINDS"
else
  fail "виды обнаруженных аномалий" "таблица пуста"
fi

# event_id детерминирован по (вид, позиция, момент): дубликатов быть
# не должно даже без мержа.
ALERT_DUPES=$(ch "
  SELECT count() FROM (
    SELECT event_id, count() AS c FROM raw.stock_alerts GROUP BY event_id HAVING c > 1
  )")
assert_eq "дублей по event_id в алертах нет" "0" "${ALERT_DUPES:-0}"

#######################################################################
step "3. Оконные агрегаты попадают в витрину"
#######################################################################

aggregates_present() {
  local n
  n=$(ch "SELECT count() FROM marts.sales_1m")
  [[ "${n:-0}" -gt 0 ]]
}

if retry_until 120 aggregates_present; then
  ROWS=$(ch "SELECT count() FROM marts.sales_1m")
  ok "минутные агрегаты записаны" "строк в marts.sales_1m: $ROWS"
else
  fail "минутные агрегаты записаны" \
       "за 120 с marts.sales_1m пуста. Минутное окно закрывается по watermark: \
нужен поток событий, попробуйте make load"
fi

# Выручка в оконных агрегатах не обязана совпадать с дневной витриной
# (разные окна и разные фильтры по статусам), но не может быть
# отрицательной или нулевой при непустом потоке.
AGG_REVENUE=$(ch "SELECT sum(revenue_minor) FROM marts.sales_1m FINAL")
assert_nonzero "выручка в оконных агрегатах положительна" "${AGG_REVENUE:-0}"

NEGATIVE_MARGIN=$(ch "SELECT count() FROM marts.sales_1m FINAL WHERE margin_minor > revenue_minor")
assert_eq "маржа нигде не превышает выручку" "0" "${NEGATIVE_MARGIN:-0}"

#######################################################################
step "4. Перезапуск TaskManager под нагрузкой не создаёт дублей"
#######################################################################

# Это главная проверка этапа: exactly-once проверяется не чтением
# конфигурации, а убийством таски под нагрузкой и сверкой счётчиков.

BEFORE_ALERTS=$(ch "SELECT count(DISTINCT event_id) FROM raw.stock_alerts")
BEFORE_WINDOWS=$(ch "SELECT count() FROM (SELECT DISTINCT window_start, category, region FROM marts.sales_1m)")
ok "счётчики до перезапуска" \
   "уникальных алертов: ${BEFORE_ALERTS:-0}, уникальных окон: ${BEFORE_WINDOWS:-0}"

echo "  запускаю фоновую нагрузку…"
"${COMPOSE[@]}" run --rm -d \
  -e LOADGEN_SCENARIO=burst \
  -e LOADGEN_RPS=4 \
  -e LOADGEN_DURATION=60s \
  loadgen >/dev/null 2>&1 || true

sleep 10

echo "  перезапускаю flink-taskmanager под нагрузкой…"
"${COMPOSE[@]}" restart flink-taskmanager >/dev/null 2>&1

# Ждём, пока джобы снова станут RUNNING: после перезапуска TaskManager
# Flink восстанавливает их из последнего чекпоинта.
jobs_recovered() {
  local running
  running=$(curl -fsS "${FLINK_UI}/jobs/overview" 2>/dev/null \
    | jq -r '[.jobs[] | select(.state=="RUNNING")] | length')
  [[ "${running:-0}" -ge 3 ]]
}

if retry_until 180 jobs_recovered; then
  ok "джобы восстановились после перезапуска TaskManager" \
     "в состоянии RUNNING: $(curl -fsS "${FLINK_UI}/jobs/overview" \
        | jq -r '[.jobs[] | select(.state=="RUNNING")] | length')"
else
  fail "джобы восстановились после перезапуска TaskManager" \
       "за 180 с меньше трёх джоб в RUNNING"
fi

# Даём джобам доработать нагрузку и сделать чекпоинт.
sleep 45

AFTER_ALERTS_TOTAL=$(ch "SELECT count() FROM raw.stock_alerts")
AFTER_ALERTS_UNIQUE=$(ch "SELECT count(DISTINCT event_id) FROM raw.stock_alerts")

# Ключевая проверка: строк всего и строк уникальных должно совпасть.
# Если при восстановлении алерт записался второй раз, разойдётся именно это.
assert_eq "в raw.stock_alerts нет дублей после перезапуска" \
  "${AFTER_ALERTS_UNIQUE:-0}" "${AFTER_ALERTS_TOTAL:-0}"

AFTER_WINDOWS_TOTAL=$(ch "SELECT count() FROM marts.sales_1m FINAL")
AFTER_WINDOWS_UNIQUE=$(ch "
  SELECT count() FROM (SELECT DISTINCT window_start, category, region FROM marts.sales_1m FINAL)")

assert_eq "в marts.sales_1m после FINAL одна строка на окно" \
  "${AFTER_WINDOWS_UNIQUE:-0}" "${AFTER_WINDOWS_TOTAL:-0}"

# Данные не должны пропасть: уникальных записей стало не меньше.
if [[ "${AFTER_ALERTS_UNIQUE:-0}" -ge "${BEFORE_ALERTS:-0}" ]]; then
  ok "данные не потерялись при перезапуске" \
     "уникальных алертов было ${BEFORE_ALERTS:-0}, стало ${AFTER_ALERTS_UNIQUE:-0}"
else
  fail "данные не потерялись при перезапуске" \
       "уникальных алертов было ${BEFORE_ALERTS:-0}, стало ${AFTER_ALERTS_UNIQUE:-0}"
fi

RESTARTS=$(curl -fsS "${FLINK_UI}/jobs/overview" \
  | jq -r '[.jobs[] | select(.state=="RUNNING")] | length')
ok "после перезапуска джоб в RUNNING" "$RESTARTS"

#######################################################################
step "5. Обогащение заказов работает"
#######################################################################

ENRICHED=$(kafka_offsets orders.enriched)
assert_nonzero "в топике orders.enriched есть сообщения" "$ENRICHED"

# unresolved_lines > 0 допустимо сразу после старта (справочник ещё
# догружается), но к этому моменту обогащение должно быть полным.
SAMPLE=$(kafka_messages orders.enriched 1 10000 | head -1)
if [[ -n "$SAMPLE" ]]; then
  UNRESOLVED=$(printf '%s' "$SAMPLE" | jq -r '.unresolved_lines // 0' 2>/dev/null || echo 0)
  CUSTOMER_NAME=$(printf '%s' "$SAMPLE" | jq -r '.customer_name // ""' 2>/dev/null || echo "")
  assert_eq "все позиции обогащены из справочника" "0" "${UNRESOLVED:-нет}"
  if [[ -n "$CUSTOMER_NAME" ]]; then
    ok "клиент обогащён наименованием из CDC" "$CUSTOMER_NAME"
  else
    fail "клиент обогащён наименованием из CDC" \
         "customer_name пуст — broadcast state справочника клиентов не наполнился"
  fi
else
  fail "удалось прочитать сообщение из orders.enriched" "топик пуст"
fi

summary "smoke-stream"
