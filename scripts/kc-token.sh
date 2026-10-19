#!/usr/bin/env bash
# Выдаёт access token Keycloak для демо-пользователя.
#
# Используется smoke-тестами и при отладке вручную:
#   TOKEN=$(scripts/kc-token.sh manager1)
#   curl -H "Authorization: Bearer $TOKEN" ...
#
# Grant password здесь уместен: это не пользовательский агент, а скрипт,
# и realm локальный. Веб использует Authorization Code + PKCE.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
[[ -f "$ROOT/.env" ]] && set -a && . "$ROOT/.env" && set +a

USERNAME="${1:-manager1}"
KC_URL="${KEYCLOAK_URL_HOST:-http://localhost:8088}"
REALM="${KEYCLOAK_REALM:-bismar}"
PASSWORD="${KEYCLOAK_DEMO_PASSWORD:?нет KEYCLOAK_DEMO_PASSWORD}"

response=$(curl -sS -X POST \
  "${KC_URL}/realms/${REALM}/protocol/openid-connect/token" \
  -H 'Content-Type: application/x-www-form-urlencoded' \
  -d 'grant_type=password' \
  -d 'client_id=web' \
  -d "username=${USERNAME}" \
  -d "password=${PASSWORD}" \
  -d 'scope=openid profile')

token=$(printf '%s' "$response" | jq -r '.access_token // empty')
if [[ -z "$token" ]]; then
  echo "kc-token: не удалось получить токен для ${USERNAME}" >&2
  printf '%s\n' "$response" | jq . >&2 2>/dev/null || printf '%s\n' "$response" >&2
  exit 1
fi

printf '%s' "$token"
