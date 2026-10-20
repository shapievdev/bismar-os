#!/usr/bin/env bash
# Render feature_store.yaml from the template and apply the feature repo.
#
# The rendered file lands next to the template inside the container and is
# never committed: it contains the Valkey password. The template is what
# lives in git.
set -euo pipefail

REPO_PATH="${FEAST_REPO_PATH:-/app/feature_repo}"
TEMPLATE="${REPO_PATH}/feature_store.template.yaml"
TARGET="${REPO_PATH}/feature_store.yaml"

if [[ ! -f "${TEMPLATE}" ]]; then
    echo "feast-render: шаблон ${TEMPLATE} не найден" >&2
    exit 1
fi

: "${TRINO_HOST:?TRINO_HOST не задан}"
: "${VALKEY_HOST:?VALKEY_HOST не задан}"

export TRINO_PORT="${TRINO_PORT:-8080}"
export TRINO_CATALOG="${TRINO_CATALOG:-iceberg}"
export TRINO_USER="${TRINO_USER:-bismar}"
export VALKEY_PORT="${VALKEY_PORT:-6379}"
export VALKEY_PASSWORD="${VALKEY_PASSWORD:-}"
export FEAST_REGISTRY_PATH="${FEAST_REGISTRY_PATH:-/app/feature_repo/data/registry.db}"
export FEAST_TRINO_DATASET="${FEAST_TRINO_DATASET:-feast}"

mkdir -p "$(dirname "${FEAST_REGISTRY_PATH}")"

# envsubst только по перечисленным переменным: без списка он съел бы
# и обычные $-подстановки, если они когда-нибудь появятся в шаблоне.
envsubst '${TRINO_HOST} ${TRINO_PORT} ${TRINO_CATALOG} ${TRINO_USER}
          ${VALKEY_HOST} ${VALKEY_PORT} ${VALKEY_PASSWORD}
          ${FEAST_REGISTRY_PATH} ${FEAST_TRINO_DATASET}' \
    < "${TEMPLATE}" > "${TARGET}"

echo "feast-render: ${TARGET} собран"

# Создаём схему для промежуточных таблиц материализации. Feast сам её
# не создаёт, и первая же материализация упала бы с SCHEMA_NOT_FOUND.
# Через python-клиент, а не CLI: CLI в образе нет, а клиент есть —
# он нужен самому Feast.
python3 - <<'PY' || echo "feast-render: схему создать не удалось, материализация может упасть" >&2
import os

import trino

connection = trino.dbapi.connect(
    host=os.environ["TRINO_HOST"],
    port=int(os.environ["TRINO_PORT"]),
    user=os.environ["TRINO_USER"],
    catalog=os.environ["TRINO_CATALOG"],
    http_scheme="http",
)
cursor = connection.cursor()
cursor.execute(
    "CREATE SCHEMA IF NOT EXISTS "
    f'{os.environ["TRINO_CATALOG"]}.{os.environ["FEAST_TRINO_DATASET"]}'
)
cursor.fetchall()
print(f'feast-render: схема {os.environ["FEAST_TRINO_DATASET"]} готова')
PY

if [[ "${1:-}" == "--apply" ]]; then
    cd "${REPO_PATH}"
    feast apply
fi
