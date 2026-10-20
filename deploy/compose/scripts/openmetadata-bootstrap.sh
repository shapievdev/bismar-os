#!/usr/bin/env bash
# Готовит каталог к работе: домены, команды, классификации — и выдаёт
# токен бота, которым потом работает ingestion.
#
# Порядок важен. Домены создаются ДО сбора метаданных: иначе сущности
# приезжают без домена, а назначать домен тысяче таблиц руками никто
# не станет, и каталог превращается в список таблиц без смысла.
#
# Аутентификация через Keycloak, как и всё остальное в окружении:
# скрипт получает токен человека-администратора (`admin-user`), им
# создаёт объекты и им же забирает JWT бота `ingestion-bot`. Отдельного
# пароля у каталога нет — один источник учётных записей.
set -euo pipefail

OM_URL="${OPENMETADATA_URL:-http://openmetadata:8585/api}"
KC_URL="${KEYCLOAK_URL:-http://keycloak:8080}"
REALM="${KEYCLOAK_REALM:-bismar}"
ADMIN_USER="${OM_ADMIN_USER:-admin-user}"
TOKEN_DIR=/token

echo "openmetadata-bootstrap: жду каталог ${OM_URL}"
for _ in $(seq 1 60); do
    if curl -fsS "${OM_URL}/v1/system/version" >/dev/null 2>&1; then break; fi
    sleep 5
done
if ! curl -fsS "${OM_URL}/v1/system/version" >/dev/null 2>&1; then
    echo "openmetadata-bootstrap: каталог не ответил за 300 с" >&2
    exit 1
fi

echo "openmetadata-bootstrap: получаю токен Keycloak для ${ADMIN_USER}"
KC_RESPONSE="$(curl -fsS -X POST \
    "${KC_URL}/realms/${REALM}/protocol/openid-connect/token" \
    -H 'Content-Type: application/x-www-form-urlencoded' \
    -d 'grant_type=password' \
    -d 'client_id=openmetadata' \
    -d "client_secret=${KC_CLIENT_SECRET_OPENMETADATA}" \
    -d "username=${ADMIN_USER}" \
    -d "password=${KEYCLOAK_DEMO_PASSWORD}" \
    -d 'scope=openid profile email')" || {
    echo "openmetadata-bootstrap: Keycloak не выдал токен." >&2
    echo "Проверьте клиента openmetadata в realm ${REALM} и KC_CLIENT_SECRET_OPENMETADATA." >&2
    exit 1
}

ADMIN_TOKEN="$(printf '%s' "$KC_RESPONSE" | python3 -c \
    'import json,sys; print(json.load(sys.stdin)["access_token"])')"
export OM_ADMIN_TOKEN="$ADMIN_TOKEN"
export OPENMETADATA_URL="$OM_URL"

python3 /governance/openmetadata/bootstrap.py

# Токен бота кладём в том, чтобы ingestion не повторял всю процедуру
# и не зависел от Keycloak: сбор метаданных не должен падать из-за
# того, что перезапускали identity provider.
echo "openmetadata-bootstrap: забираю JWT бота ingestion-bot"
BOT_TOKEN="$(curl -fsS "${OM_URL}/v1/bots/name/ingestion-bot" \
    -H "Authorization: Bearer ${ADMIN_TOKEN}" \
    | python3 -c '
import json
import sys

bot = json.load(sys.stdin)
# Токен лежит в сущности пользователя бота. Структура ответа
# различается между ветками OpenMetadata, поэтому ищем по обоим
# известным путям и падаем с понятным текстом, если не нашли.
token = (
    bot.get("botUser", {}).get("authenticationMechanism", {})
    .get("config", {}).get("JWTToken")
    or bot.get("authenticationMechanism", {}).get("config", {}).get("JWTToken")
)
if not token:
    sys.stderr.write(
        "не нашёл JWT бота в ответе каталога; "
        "ключи ответа: " + ",".join(sorted(bot)) + "\n"
    )
    raise SystemExit(1)
print(token)
')"

if [ -z "$BOT_TOKEN" ]; then
    echo "openmetadata-bootstrap: не удалось получить токен бота" >&2
    exit 1
fi

printf '%s' "$BOT_TOKEN" > "${TOKEN_DIR}/ingestion-bot.jwt"
chmod 600 "${TOKEN_DIR}/ingestion-bot.jwt"

echo "openmetadata-bootstrap: готово. Токен бота сохранён в ${TOKEN_DIR}/ingestion-bot.jwt"
echo "openmetadata-bootstrap: дальше — make ingest-metadata"
