#!/usr/bin/env bash
# smoke-ai — проверка этапа 5 (профиль ai).
#
# Проверяет не «контейнеры запущены», а что ИИ-директор СВЯЗАН с данными
# и ограничен так же, как человек:
#
#  1. LLM-шлюз отвечает и говорит, какой бэкенд выбран
#  2. база знаний проиндексирована, поиск возвращает нужный регламент
#  3. агент отвечает на вопрос о выручке, и его цифра совпадает с Cube
#  4. агент ссылается на документ базы знаний, а не на «регламент» вообще
#  5. каждый вызов инструмента виден в ответе и в трейсе Tempo с токенами
#  6. финансовому директору не даётся инструмент прогноза спроса
#  7. агент не выполняет изменяющее действие сам: создаётся предложение
#     в статусе AWAITING_APPROVAL и workflow Temporal, который ждёт сигнал
#  8. после одобрения человеком действие выполняется и попадает в журнал
#  9. одобрение доезжает по CDC в Kafka — путь «решение человека → данные»
# 10. RLS: коммерческий директор и финансовый видят разные суммы
set -euo pipefail

# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

require_running litellm
require_running qdrant
require_running ai-directors-svc

AI_SVC_PROC_PREFIX="/bismar.ai.v1.AiDirectorService"

printf 'smoke-ai: проверка этапа 5 (профиль ai)\n'

#######################################################################
step "1. LLM-шлюз и выбранный бэкенд"
#######################################################################

GATEWAY_LIVE="$(curl -sS -o /dev/null -w '%{http_code}' \
  "http://localhost:${LITELLM_HOST_PORT:-4001}/health/liveliness" || echo 000)"
assert_eq "LiteLLM отвечает на /health/liveliness" "200" "$GATEWAY_LIVE"

MODELS="$(curl -sS "http://localhost:${LITELLM_HOST_PORT:-4001}/v1/models" \
  -H "Authorization: Bearer ${LITELLM_MASTER_KEY}" || echo '{}')"
assert_contains "шлюз публикует модель bismar-chat" "bismar-chat" "$MODELS"
assert_contains "шлюз публикует модель bismar-embed" "bismar-embed" "$MODELS"

# Режим бэкенда печатается явно: отчёт «ИИ работает» без указания,
# что под ним заглушка, был бы неинформативным.
ok "режим LLM-бэкенда" "LLM_BACKEND_MODE=${LLM_BACKEND_MODE:-stub}"
if [[ "${LLM_BACKEND_MODE:-stub}" == "stub" ]]; then
  ok "это детерминированная заглушка" \
    "формулировки шаблонные; эмбеддинги, tool calling и учёт токенов — настоящие"
fi

#######################################################################
step "2. База знаний в Qdrant"
#######################################################################

COLLECTION="${QDRANT_COLLECTION:-knowledge}"
POINTS="$(curl -sS "${QDRANT}/collections/${COLLECTION}" \
  | sed -n 's/.*"points_count":\([0-9]*\).*/\1/p' | head -1)"
assert_nonzero "в коллекции ${COLLECTION} есть точки" "${POINTS:-0}"

VECTOR_SIZE="$(curl -sS "${QDRANT}/collections/${COLLECTION}" \
  | sed -n 's/.*"size":\([0-9]*\).*/\1/p' | head -1)"
assert_eq "размерность вектора совпадает с моделью эмбеддингов" \
  "${EMBED_DIM:-384}" "${VECTOR_SIZE:-0}"

#######################################################################
step "3. Агент отвечает цифрой из Cube"
#######################################################################

COMDIR_TOKEN="$(token comdir)"
if [[ -z "$COMDIR_TOKEN" ]]; then
  fail "коммерческий директор получает токен Keycloak"
  summary "smoke-ai"
  exit 1
fi
ok "коммерческий директор получает токен Keycloak" "длина: ${#COMDIR_TOKEN} байт"

ASK_RESPONSE="$(api "${AI_SVC_PROC_PREFIX}/Ask" \
  '{"director":"DIRECTOR_KIND_COMMERCIAL","question":"Какая выручка за последние 30 дней?"}' \
  "$COMDIR_TOKEN")"

ANSWER="$(printf '%s' "$ASK_RESPONSE" | python3 -c \
  'import json,sys; print(json.load(sys.stdin).get("answer",""))' 2>/dev/null || echo '')"
if [[ -n "$ANSWER" ]]; then
  ok "агент вернул ответ" "${ANSWER:0:160}"
else
  fail "агент вернул ответ" "ответ сервиса: ${ASK_RESPONSE:0:300}"
fi

# Цифра агента должна совпадать с тем, что отдаёт Cube на тот же вопрос.
# Это и есть проверка связи «агент → семантический слой»: совпадение
# случайным быть не может.
AGENT_REVENUE="$(printf '%s' "$ASK_RESPONSE" | python3 -c '
import json, sys
data = json.load(sys.stdin)
for metric in data.get("metrics", []):
    if metric.get("measure", "").startswith("sales.revenue"):
        print(metric.get("value", ""))
        break
' 2>/dev/null || echo '')"

CUBE_REVENUE="$(cube_load \
  '{"measures":["sales.revenue"],"timeDimensions":[{"dimension":"sales.order_date","dateRange":"last 30 days"}]}' \
  "$COMDIR_TOKEN" | python3 -c '
import json, sys
rows = json.load(sys.stdin).get("data", [])
print(rows[0].get("sales.revenue", "") if rows else "")
' 2>/dev/null || echo '')"

if [[ -n "$AGENT_REVENUE" && -n "$CUBE_REVENUE" ]]; then
  # Допуск 1 %: агент форматирует значение, Cube отдаёт сырое.
  assert_close "цифра агента совпадает с Cube" "$AGENT_REVENUE" "$CUBE_REVENUE" 1
else
  fail "цифра агента совпадает с Cube" \
    "агент: «${AGENT_REVENUE}», Cube: «${CUBE_REVENUE}»"
fi

#######################################################################
step "4. Ссылка на документ базы знаний"
#######################################################################

KNOWLEDGE_RESPONSE="$(api "${AI_SVC_PROC_PREFIX}/Ask" \
  '{"director":"DIRECTOR_KIND_LOGISTICS","question":"Что делать при отрицательном остатке по товару?"}' \
  "$(token logdir)")"

CITED_DOC="$(printf '%s' "$KNOWLEDGE_RESPONSE" | python3 -c '
import json, sys
refs = json.load(sys.stdin).get("knowledge", [])
print(refs[0].get("document", "") if refs else "")
' 2>/dev/null || echo '')"

if [[ -n "$CITED_DOC" ]]; then
  ok "агент сослался на документ регламента" "$CITED_DOC"
else
  fail "агент сослался на документ регламента" \
    "в ответе нет knowledge: ${KNOWLEDGE_RESPONSE:0:300}"
fi

# Регламент реакции на аномалии прямо говорит, что отрицательный остаток —
# ошибка учёта. Если агент нашёл другой документ, связка «вопрос →
# нужный регламент» не работает, даже когда поиск формально что-то вернул.
assert_contains "найден именно регламент по аномалиям" "аномал" \
  "$(printf '%s' "$KNOWLEDGE_RESPONSE" | tr 'А-Я' 'а-я')"

#######################################################################
step "5. Вызовы инструментов видны в ответе и в Tempo"
#######################################################################

TOOL_CALLS="$(printf '%s' "$KNOWLEDGE_RESPONSE" | python3 -c '
import json, sys
calls = json.load(sys.stdin).get("toolCalls", [])
print(len(calls))
print(",".join(c.get("toolName", "") for c in calls))
' 2>/dev/null || printf '0\n')"
CALLS_COUNT="$(printf '%s' "$TOOL_CALLS" | sed -n 1p)"
CALLS_NAMES="$(printf '%s' "$TOOL_CALLS" | sed -n 2p)"
assert_nonzero "агент вызвал хотя бы один инструмент" "$CALLS_COUNT"
ok "вызванные инструменты" "${CALLS_NAMES:-—}"

TOKENS="$(printf '%s' "$KNOWLEDGE_RESPONSE" | python3 -c '
import json, sys
data = json.load(sys.stdin)
print(int(data.get("inputTokens", 0)) + int(data.get("outputTokens", 0)))
' 2>/dev/null || echo 0)"
assert_nonzero "учтены токены запроса и ответа" "$TOKENS"

# В Tempo должен быть span llm.chat с числом токенов. Без этого нельзя
# ответить на вопрос «сколько стоил ответ».
sleep 3
TEMPO_LLM="$(curl -sS -G "${TEMPO}/api/search" \
  --data-urlencode 'q={ name = "llm.chat" }' \
  --data-urlencode 'limit=1' 2>/dev/null || echo '{}')"
assert_contains "в Tempo есть span llm.chat" "llm.chat" "$TEMPO_LLM"

TEMPO_TOOL="$(curl -sS -G "${TEMPO}/api/search" \
  --data-urlencode 'q={ span.bismar.tool != "" }' \
  --data-urlencode 'limit=1' 2>/dev/null || echo '{}')"
assert_contains "в Tempo есть span вызова инструмента" "ai-directors-svc" "$TEMPO_TOOL"

#######################################################################
step "6. Разные инструменты у разных директоров"
#######################################################################

FINDIR_TOKEN="$(token findir)"
FIN_RESPONSE="$(api "${AI_SVC_PROC_PREFIX}/Ask" \
  '{"director":"DIRECTOR_KIND_FINANCE","question":"Сколько мы продадим SKU-000001 за две недели?"}' \
  "$FINDIR_TOKEN")"

FIN_TOOLS="$(printf '%s' "$FIN_RESPONSE" | python3 -c '
import json, sys
calls = json.load(sys.stdin).get("toolCalls", [])
print(",".join(c.get("toolName", "") for c in calls))
' 2>/dev/null || echo '')"

if [[ "$FIN_TOOLS" == *forecast_demand* ]]; then
  fail "финансовому директору недоступен прогноз спроса" \
    "вызванные инструменты: $FIN_TOOLS"
else
  ok "финансовому директору недоступен прогноз спроса" \
    "вызванные инструменты: ${FIN_TOOLS:-нет}"
fi

#######################################################################
step "7. Агент предлагает, но не делает"
#######################################################################

PROPOSE_RESPONSE="$(api "${AI_SVC_PROC_PREFIX}/Ask" \
  '{"director":"DIRECTOR_KIND_LOGISTICS","question":"Предложи пополнить остаток по SKU-000001 на 100 штук и обоснуй."}' \
  "$(token logdir)")"
ok "вопрос, требующий изменения, отправлен" \
  "ответ: $(printf '%s' "$PROPOSE_RESPONSE" | python3 -c \
    'import json,sys; print(json.load(sys.stdin).get("answer","")[:140])' 2>/dev/null || echo '—')"

PENDING="$(api "${AI_SVC_PROC_PREFIX}/ListProposals" \
  '{"status":"PROPOSAL_STATUS_AWAITING_APPROVAL","limit":10}' "$COMDIR_TOKEN")"

PROPOSAL_ID="$(printf '%s' "$PENDING" | python3 -c '
import json, sys
items = json.load(sys.stdin).get("proposals", [])
print(items[0].get("proposalId", "") if items else "")
' 2>/dev/null || echo '')"

if [[ -n "$PROPOSAL_ID" ]]; then
  ok "создано предложение, ожидающее одобрения" "$PROPOSAL_ID"
else
  fail "создано предложение, ожидающее одобрения" \
    "список пуст: ${PENDING:0:300}"
  summary "smoke-ai"
  exit 1
fi

# Действие НЕ выполнено: в журнале действий по этому предложению
# ничего нет. Это ключевая проверка этапа — агент не может изменить
# данные сам.
LOG_BEFORE="$(pg "select count(*) from agent_action_log where proposal_id = '${PROPOSAL_ID}'")"
assert_eq "действие не выполнено до одобрения" "0" "${LOG_BEFORE:-x}"

WORKFLOW_ID="$(pg "select coalesce(workflow_id, '') from agent_proposals where proposal_id = '${PROPOSAL_ID}'")"
if [[ -n "$WORKFLOW_ID" ]]; then
  ok "запущен workflow одобрения" "$WORKFLOW_ID"
else
  fail "запущен workflow одобрения" "workflow_id пуст"
fi

# CLI запускается одноразовым контейнером из образа admin-tools:
# постоянного контейнера с CLI в стеке нет — он нужен только для
# схемы и неймспейса, а держать его живым ради exec было бы лишним.
WF_STATUS="$("${COMPOSE[@]}" run --rm --entrypoint temporal temporal-namespace \
  workflow describe \
  --address "${TEMPORAL_ADDRESS:-temporal:7233}" \
  --namespace "${TEMPORAL_NAMESPACE:-bismar}" \
  --workflow-id "$WORKFLOW_ID" --output json 2>/dev/null \
  | python3 -c '
import json, sys
try:
    data = json.load(sys.stdin)
except Exception:
    print("")
    raise SystemExit
info = data.get("workflowExecutionInfo", data)
print(info.get("status", ""))
' 2>/dev/null || echo '')"
assert_contains "workflow ждёт сигнала (RUNNING)" "RUNNING" "${WF_STATUS:-NONE}"

#######################################################################
step "8. Одобрение человеком выполняет действие"
#######################################################################

DECIDE="$(api "${AI_SVC_PROC_PREFIX}/DecideProposal" \
  "{\"proposalId\":\"${PROPOSAL_ID}\",\"approved\":true,\"comment\":\"smoke-ai\"}" \
  "$(token logdir)")"
assert_contains "решение принято" "PROPOSAL_STATUS_APPROVED" "$DECIDE"

if retry_until 30 bash -c "
  [[ \"\$(${COMPOSE[*]} exec -T -e PGPASSWORD='${POSTGRES_PASSWORD}' citus-coordinator \
      psql -tAq -h localhost -U '${POSTGRES_USER}' -d '${POSTGRES_DB}' \
      -c \"select count(*) from agent_action_log where proposal_id = '${PROPOSAL_ID}'\" \
      2>/dev/null | tr -d '[:space:]')\" == \"1\" ]]"; then
  ok "после одобрения действие записано в журнал" "agent_action_log: 1 строка"
else
  fail "после одобрения действие записано в журнал" \
    "за 30 с строка не появилась"
fi

FINAL_STATUS="$(pg "select status from agent_proposals where proposal_id = '${PROPOSAL_ID}'")"
assert_eq "предложение перешло в EXECUTED" "EXECUTED" "${FINAL_STATUS:-x}"

APPROVED_BY="$(pg "select approved_by from agent_action_log where proposal_id = '${PROPOSAL_ID}'")"
assert_eq "в журнале указан человек, одобривший действие" "logdir" "${APPROVED_BY:-x}"

#######################################################################
step "9. Одобрение доезжает по CDC в Kafka"
#######################################################################

# agent_action_log включён в публикацию bismar_cdc_pub (миграция 00006),
# поэтому Debezium создаёт топик сам. Это же и проверка требования
# «новый CDC-топик не требует правок конфигурации».
CDC_TOPIC="cdc.public.agent_action_log"
if retry_until 60 bash -c "[[ \"\$(${COMPOSE[*]} exec -T kafka \
    /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell \
    --bootstrap-server kafka:9092 --topic '${CDC_TOPIC}' 2>/dev/null \
    | awk -F: '{sum += \$3} END {print sum + 0}')\" != \"0\" ]]"; then
  ok "одобренное действие доехало в Kafka" "топик ${CDC_TOPIC}"
else
  fail "одобренное действие доехало в Kafka" \
    "за 60 с в топике ${CDC_TOPIC} нет сообщений"
fi

#######################################################################
step "10. Разграничение данных между директорами"
#######################################################################

# Коммерческий и финансовый директор привязаны к разным регионам,
# поэтому выручка у них разная. Одинаковая означала бы, что RLS
# не применяется — и агент видит больше своего директора.
COM_SUM="$(cube_load \
  '{"measures":["sales.revenue"],"timeDimensions":[{"dimension":"sales.order_date","dateRange":"last 365 days"}]}' \
  "$COMDIR_TOKEN" | python3 -c '
import json, sys
rows = json.load(sys.stdin).get("data", [])
print(rows[0].get("sales.revenue", "") if rows else "")
' 2>/dev/null || echo '')"

CEO_SUM="$(cube_load \
  '{"measures":["sales.revenue"],"timeDimensions":[{"dimension":"sales.order_date","dateRange":"last 365 days"}]}' \
  "$(token ceo)" | python3 -c '
import json, sys
rows = json.load(sys.stdin).get("data", [])
print(rows[0].get("sales.revenue", "") if rows else "")
' 2>/dev/null || echo '')"

if [[ -n "$COM_SUM" && -n "$CEO_SUM" ]]; then
  if awk -v a="$COM_SUM" -v b="$CEO_SUM" 'BEGIN { exit !(a + 0 < b + 0) }'; then
    ok "директор видит меньше, чем генеральный" \
      "коммерческий: $COM_SUM, генеральный: $CEO_SUM"
  else
    fail "директор видит меньше, чем генеральный" \
      "коммерческий: $COM_SUM, генеральный: $CEO_SUM — RLS не применяется"
  fi
else
  fail "директор видит меньше, чем генеральный" \
    "не удалось получить суммы: «$COM_SUM» и «$CEO_SUM»"
fi

#######################################################################
step "11. Прогноз спроса (если модель обучена)"
#######################################################################

FORECAST_READY="$(curl -sS -o /dev/null -w '%{http_code}' \
  "http://localhost:${DEMAND_FORECAST_HOST_PORT:-8300}/ready" || echo 000)"
if [[ "$FORECAST_READY" == "200" ]]; then
  PREDICT="$(curl -sS -X POST \
    "http://localhost:${DEMAND_FORECAST_HOST_PORT:-8300}/predict" \
    -H 'Content-Type: application/json' \
    -d '{"sku":"SKU-000001","horizon_days":14}' || echo '{}')"
  assert_contains "сервис прогноза отдаёт forecast_qty" "forecast_qty" "$PREDICT"
  assert_contains "в ответе указана версия модели" "model_version" "$PREDICT"
else
  # Это не падение: модель обучается отдельной командой и требует
  # профиля lake. Пропуск назван вслух, а не замаскирован.
  ok "прогноз спроса пропущен" \
    "/ready вернул ${FORECAST_READY}: выполните make dbt-build, make feast-materialize и make train-forecast (нужен профиль lake)"
fi

summary "smoke-ai"
