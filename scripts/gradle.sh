#!/usr/bin/env bash
# Запуск Gradle для flink-jobs.
#
# Порядок выбора: wrapper в репозитории → локальный gradle → официальный
# образ. Тот же принцип, что у scripts/buf.sh и scripts/lint-terraform.sh:
# локальный тулчейн не обязателен, но если он есть — используется он,
# потому что это быстрее.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
GRADLE_IMAGE="gradle:9.8.1-jdk21-noble"

cd "$ROOT/flink-jobs"

if [[ -x ./gradlew ]]; then
    exec ./gradlew "$@"
fi

if command -v gradle >/dev/null 2>&1; then
    exec gradle "$@"
fi

if command -v docker >/dev/null 2>&1; then
    # Кеш Gradle в именованном томе: иначе каждая сборка заново тянет
    # ~400 МБ зависимостей Flink, Iceberg и Hadoop.
    exec docker run --rm \
        -v "$ROOT/flink-jobs:/src" \
        -v "$ROOT/proto:/proto:ro" \
        -v bismar_flink-gradle-cache:/gradle-cache \
        -e GRADLE_USER_HOME=/gradle-cache \
        -w /src \
        "$GRADLE_IMAGE" gradle --no-daemon "$@"
fi

echo "gradle.sh: не найден ни ./gradlew, ни gradle, ни docker — пропускаю: gradle $*" >&2
exit 0
