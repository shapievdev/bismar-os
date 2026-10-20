#!/usr/bin/env bash
# Общие функции smoke-тестов.
#
# Принцип: каждая проверка печатает, что именно проверяет и каким значением
# это подтверждается. Smoke-тест, который пишет только «OK», бесполезен при
# разборе падения — непонятно, что он вообще сравнивал.

set -euo pipefail

SMOKE_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
COMPOSE_DIR="$SMOKE_ROOT/deploy/compose"
COMPOSE=(docker compose --project-directory "$COMPOSE_DIR" -f "$COMPOSE_DIR/docker-compose.yml")

if [[ -f "$SMOKE_ROOT/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  . "$SMOKE_ROOT/.env"
  set +a
fi

API="http://localhost:${API_GATEWAY_HOST_PORT:-8010}"
CUBE="http://localhost:${CUBE_API_HOST_PORT:-4000}"
SR="http://localhost:${SCHEMA_REGISTRY_HOST_PORT:-8081}"
CONNECT="http://localhost:${KAFKA_CONNECT_HOST_PORT:-8083}"
TEMPO="http://localhost:${TEMPO_HOST_PORT:-3200}"
GLITCHTIP="http://localhost:${GLITCHTIP_HOST_PORT:-8800}"
FLINK="http://localhost:${FLINK_UI_HOST_PORT:-8091}"
TRINO="http://localhost:${TRINO_HOST_PORT:-8082}"
LAKEKEEPER="http://localhost:${LAKEKEEPER_HOST_PORT:-8181}"
QDRANT="http://localhost:${QDRANT_HOST_PORT:-6333}"
MLFLOW="http://localhost:${MLFLOW_HOST_PORT:-5001}"
OPENMETADATA="http://localhost:${OPENMETADATA_HOST_PORT:-8585}"
OPENMETADATA_ADMIN="http://localhost:${OPENMETADATA_ADMIN_HOST_PORT:-8586}"

CHECKS_RUN=0
CHECKS_FAILED=0
FAILED_NAMES=()

C_OK=$'\033[32m'
C_FAIL=$'\033[31m'
C_DIM=$'\033[2m'
C_OFF=$'\033[0m'

step() { printf '\n%s▸ %s%s\n' "$C_DIM" "$1" "$C_OFF"; }

ok() {
  CHECKS_RUN=$((CHECKS_RUN + 1))
  printf '  %s✔%s %s\n' "$C_OK" "$C_OFF" "$1"
  [[ $# -gt 1 ]] && printf '      %s%s%s\n' "$C_DIM" "$2" "$C_OFF"
  return 0
}

fail() {
  CHECKS_RUN=$((CHECKS_RUN + 1))
  CHECKS_FAILED=$((CHECKS_FAILED + 1))
  FAILED_NAMES+=("$1")
  printf '  %s✘%s %s\n' "$C_FAIL" "$C_OFF" "$1"
  [[ $# -gt 1 ]] && printf '      %s%s%s\n' "$C_DIM" "$2" "$C_OFF"
  return 0
}

# assert_eq ОПИСАНИЕ ОЖИДАЕМОЕ ФАКТИЧЕСКОЕ
assert_eq() {
  local what="$1" want="$2" got="$3"
  if [[ "$want" == "$got" ]]; then
    ok "$what" "значение: $got"
  else
    fail "$what" "ожидалось «$want», получено «$got»"
  fi
}

# assert_nonzero ОПИСАНИЕ ЗНАЧЕНИЕ
assert_nonzero() {
  local what="$1" got="${2:-0}"
  if [[ "$got" =~ ^[0-9]+$ ]] && (( got > 0 )); then
    ok "$what" "значение: $got"
  else
    fail "$what" "ожидалось число больше нуля, получено «$got»"
  fi
}

# assert_contains ОПИСАНИЕ ПОДСТРОКА ТЕКСТ
assert_contains() {
  local what="$1" needle="$2" haystack="$3"
  if [[ "$haystack" == *"$needle"* ]]; then
    ok "$what" "найдено: $needle"
  else
    fail "$what" "в ответе нет «$needle»; ответ: ${haystack:0:200}"
  fi
}

# Относительное расхождение двух чисел не больше tolerance (в процентах).
# Нужно там, где два пути вычисления округляют по-разному.
assert_close() {
  local what="$1" a="$2" b="$3" tolerance="${4:-0}"
  local diff
  diff=$(awk -v a="$a" -v b="$b" 'BEGIN {
      if (a == 0 && b == 0) { print 0; exit }
      d = a - b; if (d < 0) d = -d;
      base = (a > b ? a : b); if (base == 0) base = 1;
      printf "%.6f", d / base * 100
  }')
  if awk -v d="$diff" -v t="$tolerance" 'BEGIN { exit !(d <= t) }'; then
    ok "$what" "$a ≈ $b (расхождение ${diff} %, допуск ${tolerance} %)"
  else
    fail "$what" "$a ≠ $b (расхождение ${diff} %, допуск ${tolerance} %)"
  fi
}

# ch SQL — запрос к ClickHouse, результат в stdout без оформления.
ch() {
  "${COMPOSE[@]}" exec -T clickhouse clickhouse-client \
    --user "${CLICKHOUSE_USER}" --password "${CLICKHOUSE_PASSWORD}" \
    --query "$1" 2>/dev/null | tr -d '\r'
}

# trino_query SQL — запрос к Trino, результат в stdout без оформления.
# Нужен профиль lake.
trino_query() {
  "${COMPOSE[@]}" exec -T trino trino --output-format=CSV_UNQUOTED \
    --execute "$1" 2>/dev/null | tr -d '\r' | tail -1
}

# pg SQL — запрос к координатору Citus.
pg() {
  "${COMPOSE[@]}" exec -T -e PGPASSWORD="${POSTGRES_PASSWORD}" citus-coordinator \
    psql -tAq -h localhost -U "${POSTGRES_USER}" -d "${POSTGRES_DB}" -c "$1" 2>/dev/null | tr -d '\r'
}

# kafka_messages ТОПИК СКОЛЬКО [ТАЙМАУТ_МС] — прочитать сообщения с начала.
kafka_messages() {
  local topic="$1" count="${2:-1}" timeout="${3:-15000}"
  "${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka:9092 \
    --topic "$topic" \
    --from-beginning \
    --max-messages "$count" \
    --timeout-ms "$timeout" 2>/dev/null || true
}

# kafka_offsets ТОПИК — суммарный конечный offset по всем партициям.
kafka_offsets() {
  local topic="$1"
  "${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-run-class.sh \
    kafka.tools.GetOffsetShell --bootstrap-server kafka:9092 --topic "$topic" 2>/dev/null \
    | awk -F: '{sum += $3} END {print sum + 0}'
}

# token ЛОГИН — access token Keycloak.
token() {
  "$SMOKE_ROOT/scripts/kc-token.sh" "${1:-manager1}"
}

# api ПРОЦЕДУРА JSON ТОКЕН — вызов ConnectRPC через api-gateway.
api() {
  local procedure="$1" body="$2" tok="$3"
  curl -sS -X POST "${API}${procedure}" \
    -H 'Content-Type: application/json' \
    -H 'Connect-Protocol-Version: 1' \
    -H "Authorization: Bearer ${tok}" \
    -d "$body"
}

# cube_load JSON_QUERY ТОКЕН — запрос к Cube.
cube_load() {
  local query="$1" tok="$2"
  curl -sS -G "${CUBE}/cubejs-api/v1/load" \
    --data-urlencode "query=${query}" \
    -H "Authorization: ${tok}"
}

# retry_until СЕКУНД КОМАНДА... — повторять, пока команда не вернёт 0.
# Возвращает 1 при истечении срока. Нужно для проверок «не позже чем через N с».
retry_until() {
  local deadline_s="$1"; shift
  local deadline=$(( $(date +%s) + deadline_s ))
  while :; do
    if "$@"; then return 0; fi
    if (( $(date +%s) >= deadline )); then return 1; fi
    sleep 1
  done
}

summary() {
  local name="$1"
  printf '\n'
  if (( CHECKS_FAILED == 0 )); then
    printf '%s✔ %s: %d проверок, все зелёные%s\n' "$C_OK" "$name" "$CHECKS_RUN" "$C_OFF"
    return 0
  fi
  printf '%s✘ %s: %d из %d проверок упали%s\n' \
    "$C_FAIL" "$name" "$CHECKS_FAILED" "$CHECKS_RUN" "$C_OFF"
  for n in "${FAILED_NAMES[@]}"; do
    printf '    - %s\n' "$n"
  done
  return 1
}

require_running() {
  local svc="$1"
  if ! "${COMPOSE[@]}" ps --services --filter status=running 2>/dev/null | grep -qx "$svc"; then
    echo "smoke: сервис $svc не запущен. Поднимите нужный профиль." >&2
    exit 1
  fi
}
