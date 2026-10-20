#!/usr/bin/env bash
# Бенчмарк записи журнала движений остатков: Postgres против YDB.
#
# ЧТО ЭТОТ БЕНЧМАРК ИЗМЕРЯЕТ И ЧТО НЕТ
#
# Измеряет: пропускную способность записи в журнал через ОДИН И ТОТ ЖЕ
# интерфейс (services/pkg/ledger) на двух реализациях.
# Сравнение корректно именно потому, что меняется только хранилище —
# сервис, вызовы и форма данных те же.
#
# НЕ измеряет: какая БД «быстрее» в принципе. На одной машине с 8–16 ГБ
# RAM обе работают в условиях, далёких от тех, под которые
# проектировались. YDB показывает преимущество на горизонтальном
# масштабировании, которого в single-node развёртывании нет вообще.
#
# ОСОБО на Apple Silicon: образ local-ydb публикуется только под amd64
# и идёт через эмуляцию. Сравнивать эмулированный YDB с нативным
# Postgres бессмысленно — скрипт предупреждает об этом и продолжает,
# потому что проверка работоспособности интерфейса всё равно полезна.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_DIR="$ROOT/deploy/compose"
COMPOSE=(docker compose --project-directory "$COMPOSE_DIR" -f "$COMPOSE_DIR/docker-compose.yml")

set -a
# shellcheck disable=SC1091
[[ -f "$ROOT/.env" ]] && . "$ROOT/.env"
set +a

MOVEMENTS="${BENCH_MOVEMENTS:-5000}"
BATCH="${BENCH_BATCH:-100}"

ARCH="$(uname -m)"
if [[ "$ARCH" == "arm64" || "$ARCH" == "aarch64" ]]; then
    cat <<'WARN'

⚠  Вы на arm64. Образ ydbplatform/local-ydb публикуется только под amd64
   и работает через эмуляцию. Цифры YDB в этом прогоне отражают скорость
   эмуляции, а не самой БД, и сравнивать их с Postgres нельзя.

   Бенчмарк всё равно полезен: он проверяет, что одна и та же логика
   сервиса работает на обеих реализациях журнала.

WARN
fi

run_bench() {
    local backend="$1"
    echo
    echo "────────────────────────────────────────────────────────────"
    echo " Журнал: ${backend}, движений: ${MOVEMENTS}, батч: ${BATCH}"
    echo "────────────────────────────────────────────────────────────"

    "${COMPOSE[@]}" run --rm \
        -e STOCK_LEDGER_BACKEND="$backend" \
        -e BENCH_MOVEMENTS="$MOVEMENTS" \
        -e BENCH_BATCH="$BATCH" \
        ledger-bench
}

echo "bench-ledger: проверяю, что stock-svc доступен"
require_backend() {
    local backend="$1" service="$2"
    if ! "${COMPOSE[@]}" ps --services --filter status=running | grep -qx "$service"; then
        echo "bench-ledger: сервис $service не запущен — бэкенд $backend пропущен" >&2
        return 1
    fi
}

results=()

if require_backend postgres citus-coordinator; then
    run_bench postgres && results+=("postgres")
fi

if require_backend ydb ydb; then
    run_bench ydb && results+=("ydb")
else
    echo "bench-ledger: YDB не запущен. Поднять: make up-ydb"
fi

echo
if (( ${#results[@]} == 2 )); then
    echo "bench-ledger: прогнаны оба бэкенда. Цифры выше — пропускная"
    echo "способность записи через один и тот же интерфейс журнала."
    if [[ "$ARCH" == "arm64" || "$ARCH" == "aarch64" ]]; then
        echo
        echo "Напоминание: YDB работал через эмуляцию, прямое сравнение"
        echo "с Postgres на этой машине некорректно."
    fi
else
    echo "bench-ledger: прогнан только ${results[*]:-ни один бэкенд}"
fi
