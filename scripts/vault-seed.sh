#!/usr/bin/env bash
# Заливает секреты из .env в Vault.
#
# Это единственное место, где значения переходят из .env в Vault.
# Дальше их читает только Vault Secrets Operator, а поды получают
# обычные Secret'ы — в манифестах паролей нет (правило 5 ТЗ).
#
# Почему не наоборот (Vault как источник, .env как производное):
# compose-режим работает без Vault, и единственный источник значений
# для обоих режимов — .env. Vault здесь выполняет свою роль
# (доставка секретов в k8s), а не роль хранилища истины для ноутбука.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

if [[ ! -f "$ROOT/.env" ]]; then
    echo "vault-seed: нет .env. Скопируйте .env.example и заполните." >&2
    exit 1
fi

set -a
# shellcheck disable=SC1091
. "$ROOT/.env"
set +a

VAULT_ADDR="${VAULT_ADDR:-http://127.0.0.1:18200}"
VAULT_TOKEN="${VAULT_DEV_ROOT_TOKEN:?VAULT_DEV_ROOT_TOKEN не задан в .env}"

api() {
    local method="$1" path="$2" body="${3:-}"
    local args=(-sS -X "$method" "${VAULT_ADDR}/v1/${path}"
        -H "X-Vault-Token: ${VAULT_TOKEN}")
    [[ -n "$body" ]] && args+=(-H 'Content-Type: application/json' -d "$body")
    curl "${args[@]}"
}

echo "vault-seed: жду Vault на ${VAULT_ADDR}"
for _ in $(seq 1 60); do
    if curl -fsS "${VAULT_ADDR}/v1/sys/health" >/dev/null 2>&1; then break; fi
    sleep 2
done
if ! curl -fsS "${VAULT_ADDR}/v1/sys/health" >/dev/null 2>&1; then
    echo "vault-seed: Vault не ответил за 120 с." >&2
    echo "Поднят ли кластер? make k8s-up" >&2
    exit 1
fi

# put ПУТЬ JSON_ДАННЫХ
put() {
    local path="$1" data="$2"
    local response
    response="$(api POST "bismar/data/${path}" "{\"data\":${data}}")"
    if printf '%s' "$response" | grep -q '"errors":\[\]' ||
        printf '%s' "$response" | grep -q '"version"'; then
        echo "  ✔ bismar/${path}"
    else
        echo "  ✘ bismar/${path}: ${response:0:200}" >&2
        return 1
    fi
}

# Ключи внутри секрета — это ИМЕНА ПЕРЕМЕННЫХ ОКРУЖЕНИЯ сервисов:
# VSO создаёт Secret, в котором каждый ключ становится переменной
# через envFrom. Поэтому имена здесь совпадают с теми, что читает
# services/pkg/config, а не выдуманы заново.
echo "vault-seed: заливаю секреты"

put postgres "$(cat <<JSON
{
  "POSTGRES_USER": "${POSTGRES_USER}",
  "POSTGRES_PASSWORD": "${POSTGRES_PASSWORD}",
  "POSTGRES_DB": "${POSTGRES_DB}"
}
JSON
)"

put valkey "$(cat <<JSON
{
  "VALKEY_PASSWORD": "${VALKEY_PASSWORD}"
}
JSON
)"

put keycloak "$(cat <<JSON
{
  "KC_CLIENT_SECRET_API_GATEWAY": "${KC_CLIENT_SECRET_API_GATEWAY}",
  "KEYCLOAK_DEMO_PASSWORD": "${KEYCLOAK_DEMO_PASSWORD}"
}
JSON
)"

put clickhouse "$(cat <<JSON
{
  "CLICKHOUSE_USER": "${CLICKHOUSE_USER}",
  "CLICKHOUSE_PASSWORD": "${CLICKHOUSE_PASSWORD}"
}
JSON
)"

# Секрет Argo CD для OIDC: Argo CD ищет его по ключу
# oidc.keycloak.clientSecret в Secret'е argocd-secret, поэтому
# имя ключа здесь именно такое, а не KC_CLIENT_SECRET_ARGOCD.
put argocd "$(cat <<JSON
{
  "oidc.keycloak.clientSecret": "${KC_CLIENT_SECRET_ARGOCD}"
}
JSON
)"

echo ""
echo "vault-seed: готово. Проверить:"
echo "  curl -s -H \"X-Vault-Token: \$VAULT_DEV_ROOT_TOKEN\" \\"
echo "    ${VAULT_ADDR}/v1/bismar/data/postgres | python3 -m json.tool"
echo ""
echo "Vault UI: ${VAULT_ADDR}/ui (токен из .env)"
