#!/usr/bin/env bash
# Ждёт, пока сервисы профиля станут healthy, и показывает, кто именно
# не поднялся.
#
# Отдельный скрипт, а не `docker compose up --wait`: тот ждёт ВСЕ сервисы
# профиля, включая одноразовые задачи, и не умеет объяснить, что именно
# пошло не так. Здесь при неудаче печатаются логи виновника.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_DIR="$ROOT/deploy/compose"
COMPOSE=(docker compose --project-directory "$COMPOSE_DIR" -f "$COMPOSE_DIR/docker-compose.yml")

PROFILE="${1:-core}"
TIMEOUT="${WAIT_TIMEOUT:-600}"

# Сервисы с healthcheck по профилям. Одноразовые задачи сюда не входят:
# их завершение гарантируют depends_on в compose.
case "$PROFILE" in
  core)
    SERVICES=(citus-coordinator citus-worker-1 valkey seaweedfs kafka
              schema-registry kafka-connect clickhouse keycloak
              catalog-svc stock-svc orders-svc workflows api-gateway web
              cube otel-collector victoriametrics loki tempo grafana glitchtip)
    ;;
  stream)  SERVICES=(flink-jobmanager flink-taskmanager) ;;
  lake)    SERVICES=(lakekeeper trino spark-master dagster) ;;
  ai)      SERVICES=(qdrant litellm mlflow demand-forecast ai-directors-svc) ;;
  gpu)     SERVICES=(vllm-chat) ;;
  governance) SERVICES=(opensearch openmetadata) ;;
  ydb)     SERVICES=(ydb) ;;
  mpp)     SERVICES=(cloudberry) ;;
  all)
    SERVICES=(citus-coordinator kafka schema-registry clickhouse keycloak
              api-gateway web cube flink-jobmanager lakekeeper trino dagster
              qdrant litellm opensearch openmetadata)
    ;;
  *)
    echo "wait-healthy: неизвестный профиль '$PROFILE'" >&2
    exit 1
    ;;
esac

state_of() {
  # Health, если он есть; иначе состояние контейнера.
  local svc="$1" cid
  cid=$("${COMPOSE[@]}" ps -q "$svc" 2>/dev/null | head -1)
  if [[ -z "$cid" ]]; then
    echo "absent"
    return
  fi
  docker inspect --format \
    '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' \
    "$cid" 2>/dev/null || echo "unknown"
}

printf 'wait-healthy: жду профиль %s (таймаут %s с)\n' "$PROFILE" "$TIMEOUT"

deadline=$(( $(date +%s) + TIMEOUT ))
declare -A reported=()

while :; do
  pending=()
  failed=()

  for svc in "${SERVICES[@]}"; do
    st=$(state_of "$svc")
    case "$st" in
      healthy|running)
        if [[ -z "${reported[$svc]:-}" ]]; then
          printf '  ✔ %-22s %s\n' "$svc" "$st"
          reported[$svc]=1
        fi
        ;;
      absent)
        # Сервис не входит в поднятый набор профилей — это не ошибка.
        ;;
      exited|dead)
        failed+=("$svc:$st")
        ;;
      *)
        pending+=("$svc:$st")
        ;;
    esac
  done

  if (( ${#failed[@]} > 0 )); then
    echo "wait-healthy: сервисы упали: ${failed[*]}" >&2
    for entry in "${failed[@]}"; do
      svc="${entry%%:*}"
      echo "--- последние логи $svc ---" >&2
      "${COMPOSE[@]}" logs --tail=40 "$svc" >&2 || true
    done
    exit 1
  fi

  if (( ${#pending[@]} == 0 )); then
    echo "wait-healthy: профиль $PROFILE готов"
    exit 0
  fi

  if (( $(date +%s) >= deadline )); then
    echo "wait-healthy: таймаут. Не готовы: ${pending[*]}" >&2
    for entry in "${pending[@]}"; do
      svc="${entry%%:*}"
      echo "--- последние логи $svc ---" >&2
      "${COMPOSE[@]}" logs --tail=40 "$svc" >&2 || true
    done
    exit 1
  fi

  sleep 5
done
