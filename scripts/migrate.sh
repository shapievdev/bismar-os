#!/usr/bin/env bash
# Запускает миграции goose в контейнере migrate.
#
# Миграции запускаются при `make up-core` автоматически (depends_on);
# эта цель нужна для повторного прогона после правки SQL.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_DIR="$ROOT/deploy/compose"
COMPOSE=(docker compose --project-directory "$COMPOSE_DIR" -f "$COMPOSE_DIR/docker-compose.yml")

CMD="${1:-up}"

echo "migrate: goose $CMD"
"${COMPOSE[@]}" run --rm migrate "$CMD"

echo "migrate: применённые версии"
"${COMPOSE[@]}" run --rm migrate status
