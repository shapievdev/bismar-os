#!/usr/bin/env bash
# Сборка образа Apache Cloudberry из исходников.
#
# ЧЕСТНОЕ ПРЕДУПРЕЖДЕНИЕ
# Готового образа СЕРВЕРА Cloudberry не существует ни под одну
# архитектуру. На Docker Hub в репозитории apache/incubator-cloudberry
# лежат только образы cbdb-build-* и cbdb-test-* — это окружения ДЛЯ
# сборки, а не собранный сервер (проверено 19.10.2026).
#
# Поэтому профиль mpp требует локальной сборки: ~40–60 минут и ~12 ГБ
# диска. Он опциональный и не входит в up-all.
#
# Обоснование выбора и альтернатива для прода (Arenadata DB):
# docs/adr/0009-cloudberry-vs-arenadata.md
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

set -a
# shellcheck disable=SC1091
[[ -f "$ROOT/.env" ]] && . "$ROOT/.env"
set +a

VERSION="${CLOUDBERRY_VERSION:-2.1.0-incubating}"
IMAGE="bismar/cloudberry:${VERSION}"
DOCKERFILE="$ROOT/deploy/compose/images/cloudberry/Dockerfile"

if docker image inspect "$IMAGE" >/dev/null 2>&1; then
    echo "cloudberry-build: образ $IMAGE уже собран"
    echo "  Пересобрать: docker rmi $IMAGE && make up-mpp"
    exit 0
fi

cat <<WARN

┌──────────────────────────────────────────────────────────────────────┐
│  Сборка Apache Cloudberry из исходников                              │
│                                                                      │
│  Готового образа сервера не существует — только окружения сборки.    │
│  Ожидаемое время: 40–60 минут. Потребуется ~12 ГБ свободного диска.  │
│                                                                      │
│  Профиль mpp опциональный: он демонстрирует загрузку gold-витрин     │
│  в классический MPP-DWH и сверку цифр с Trino. Если это не нужно,    │
│  профиль можно не поднимать — остальная платформа от него не зависит.│
└──────────────────────────────────────────────────────────────────────┘

WARN

if [[ "${CLOUDBERRY_BUILD_YES:-}" != "1" ]]; then
    read -r -p "Продолжить сборку? [y/N] " answer
    case "$answer" in
        [yY]|[yY][eE][sS]) ;;
        *)
            echo "cloudberry-build: отменено. Чтобы собрать без вопроса:"
            echo "  CLOUDBERRY_BUILD_YES=1 make up-mpp"
            exit 1
            ;;
    esac
fi

AVAILABLE_GB=$(df -g "$ROOT" 2>/dev/null | awk 'NR==2 {print $4}' \
    || df -BG "$ROOT" | awk 'NR==2 {gsub("G","",$4); print $4}')
if [[ -n "${AVAILABLE_GB:-}" ]] && (( AVAILABLE_GB < 15 )); then
    echo "cloudberry-build: свободно всего ${AVAILABLE_GB} ГБ, нужно минимум 15" >&2
    exit 1
fi

echo "cloudberry-build: собираю $IMAGE"
docker build \
    --build-arg CLOUDBERRY_VERSION="$VERSION" \
    -t "$IMAGE" \
    -f "$DOCKERFILE" \
    "$ROOT/deploy/compose/images/cloudberry"

echo "cloudberry-build: образ $IMAGE готов"
