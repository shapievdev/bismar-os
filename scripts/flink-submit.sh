#!/usr/bin/env bash
# Отправляет Flink-джобы в session-кластер.
#
# Идемпотентно: джоба с таким же именем уже запущена — пропускается,
# а не запускается второй раз. Два экземпляра одной джобы дали бы дубли
# в витрине и конфликт transactional.id в Kafka-sink.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_DIR="$ROOT/deploy/compose"
COMPOSE=(docker compose --project-directory "$COMPOSE_DIR" -f "$COMPOSE_DIR/docker-compose.yml")

set -a
# shellcheck disable=SC1091
[[ -f "$ROOT/.env" ]] && . "$ROOT/.env"
set +a

FLINK_UI="http://localhost:${FLINK_UI_HOST_PORT:-8091}"
MAIN_CLASS="pro.bismar.flink.MainKt"

# Джобы профиля stream. cdc-to-iceberg относится к профилю lake
# и запускается отдельно: без Lakekeeper он падает на инициализации каталога.
STREAM_JOBS=(sales-aggregates order-enrichment stock-anomalies)
LAKE_JOBS=(cdc-to-iceberg)

usage() {
  cat >&2 <<EOF
Использование: $(basename "$0") <all|stream|lake|имя-джобы> [--restart]

  all      джобы профилей stream и lake
  stream   ${STREAM_JOBS[*]}
  lake     ${LAKE_JOBS[*]}

  --restart  остановить запущенную джобу с савепойнтом и запустить заново
EOF
  exit 2
}

jar_path() {
  # Jar лежит в томе flink-jars, смонтированном в usrlib.
  "${COMPOSE[@]}" exec -T flink-jobmanager \
    sh -c 'ls /opt/flink/usrlib/*-all.jar 2>/dev/null | head -1' | tr -d '\r'
}

running_jobs() {
  curl -fsS "${FLINK_UI}/jobs/overview" 2>/dev/null \
    | jq -r '.jobs[] | select(.state == "RUNNING") | .name' || true
}

job_id_of() {
  local name="$1"
  curl -fsS "${FLINK_UI}/jobs/overview" 2>/dev/null \
    | jq -r --arg n "$name" '.jobs[] | select(.name == $n and .state == "RUNNING") | .jid' \
    | head -1
}

stop_with_savepoint() {
  local name="$1" jid
  jid=$(job_id_of "$name")
  [[ -z "$jid" ]] && return 0

  echo "flink-submit: останавливаю «$name» ($jid) с савепойнтом"
  # Савепойнт, а не cancel: состояние окон и broadcast-справочников
  # должно сохраниться, иначе после перезапуска агрегаты посчитаются
  # заново с начала топика.
  curl -fsS -X POST "${FLINK_UI}/jobs/${jid}/stop" \
    -H 'Content-Type: application/json' \
    -d "{\"targetDirectory\":\"${FLINK_SAVEPOINT_DIR}\",\"drain\":false}" >/dev/null

  for _ in $(seq 1 60); do
    [[ -z "$(job_id_of "$name")" ]] && { echo "flink-submit: «$name» остановлена"; return 0; }
    sleep 2
  done
  echo "flink-submit: «$name» не остановилась за 120 с" >&2
  return 1
}

submit() {
  local job="$1" jar
  jar=$(jar_path)
  if [[ -z "$jar" ]]; then
    echo "flink-submit: jar не найден в /opt/flink/usrlib." >&2
    echo "  Выполните: docker compose run --rm flink-jobs-build" >&2
    return 1
  fi

  if running_jobs | grep -qx "$job"; then
    echo "flink-submit: «$job» уже запущена, пропускаю"
    return 0
  fi

  echo "flink-submit: запускаю «$job» (jar: $(basename "$jar"))"
  "${COMPOSE[@]}" exec -T flink-jobmanager \
    flink run --detached --class "$MAIN_CLASS" "$jar" "$job"

  # Проверяем, что джоба действительно перешла в RUNNING: `flink run
  # --detached` возвращает успех сразу после приёма задания, а упасть
  # она может через секунду на подключении к ClickHouse.
  for _ in $(seq 1 30); do
    if running_jobs | grep -qx "$job"; then
      echo "flink-submit: «$job» в состоянии RUNNING"
      return 0
    fi
    sleep 2
  done

  echo "flink-submit: «$job» не перешла в RUNNING за 60 с" >&2
  curl -fsS "${FLINK_UI}/jobs/overview" | jq '.jobs[] | {name, state}' >&2 || true
  echo "  Логи: SVC=flink-taskmanager make logs" >&2
  return 1
}

target="${1:-}"
restart=false
[[ "${2:-}" == "--restart" ]] && restart=true
[[ -z "$target" ]] && usage

echo "flink-submit: ждём JobManager ${FLINK_UI}"
for _ in $(seq 1 60); do
  curl -fsS "${FLINK_UI}/overview" >/dev/null 2>&1 && break
  sleep 2
done
curl -fsS "${FLINK_UI}/overview" >/dev/null || {
  echo "flink-submit: JobManager недоступен по ${FLINK_UI}" >&2
  exit 1
}

case "$target" in
  all)    jobs=("${STREAM_JOBS[@]}" "${LAKE_JOBS[@]}") ;;
  stream) jobs=("${STREAM_JOBS[@]}") ;;
  lake)   jobs=("${LAKE_JOBS[@]}") ;;
  *)      jobs=("$target") ;;
esac

failed=()
for job in "${jobs[@]}"; do
  if [[ "$restart" == true ]]; then
    stop_with_savepoint "$job" || true
  fi
  submit "$job" || failed+=("$job")
done

echo
echo "flink-submit: запущенные джобы"
running_jobs | sed 's/^/  /'

if (( ${#failed[@]} > 0 )); then
  echo "flink-submit: не удалось запустить: ${failed[*]}" >&2
  exit 1
fi
