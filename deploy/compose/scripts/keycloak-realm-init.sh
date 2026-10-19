#!/bin/sh
# Разворачивает realm-bismar.template.json в готовый JSON, подставляя секреты
# из окружения, и кладёт результат в том, который читает Keycloak.
#
# Почему отдельный контейнер, а не sed внутри Keycloak: образ Keycloak
# собран на UBI-micro, в нём нет sed и нет оболочки, пригодной для скриптов.
#
# В репозитории лежит только шаблон с плейсхолдерами __NAME__ — пароли
# и секреты клиентов туда не попадают (правило 5 ТЗ).
set -eu

TEMPLATE=/template/realm-bismar.template.json
OUT=/import/realm-bismar.json

: "${KEYCLOAK_DEMO_PASSWORD:?KEYCLOAK_DEMO_PASSWORD is required}"

test -f "$TEMPLATE" || {
    echo "keycloak-realm-init: не найден шаблон $TEMPLATE" >&2
    exit 1
}

mkdir -p /import

sed \
    -e "s|__KC_DEMO_PASSWORD__|${KEYCLOAK_DEMO_PASSWORD}|g" \
    -e "s|__KC_CLIENT_SECRET_API_GATEWAY__|${KC_CLIENT_SECRET_API_GATEWAY}|g" \
    -e "s|__KC_CLIENT_SECRET_WEB__|${KC_CLIENT_SECRET_WEB}|g" \
    -e "s|__KC_CLIENT_SECRET_CUBE__|${KC_CLIENT_SECRET_CUBE}|g" \
    -e "s|__KC_CLIENT_SECRET_GRAFANA__|${KC_CLIENT_SECRET_GRAFANA}|g" \
    -e "s|__KC_CLIENT_SECRET_DAGSTER__|${KC_CLIENT_SECRET_DAGSTER}|g" \
    -e "s|__KC_CLIENT_SECRET_OPENMETADATA__|${KC_CLIENT_SECRET_OPENMETADATA}|g" \
    -e "s|__KC_CLIENT_SECRET_ARGOCD__|${KC_CLIENT_SECRET_ARGOCD}|g" \
    -e "s|__KC_CLIENT_SECRET_AI_DIRECTORS__|${KC_CLIENT_SECRET_AI_DIRECTORS}|g" \
    "$TEMPLATE" > "$OUT"

# Ни один плейсхолдер не должен остаться: иначе Keycloak импортирует realm
# с литералом вместо пароля, и вход тихо не заработает.
if grep -q '__KC_' "$OUT"; then
    echo "keycloak-realm-init: в результате остались неподставленные плейсхолдеры:" >&2
    grep -o '__KC_[A-Z_]*__' "$OUT" | sort -u >&2
    exit 1
fi

# Проверяем, что получился валидный JSON: ошибка здесь дешевле, чем
# непонятный отказ импорта внутри Keycloak.
if command -v jq >/dev/null 2>&1; then
    jq -e '.realm == "bismar" and (.users | length) > 0' "$OUT" >/dev/null || {
        echo "keycloak-realm-init: получился некорректный realm JSON" >&2
        exit 1
    }
fi

echo "keycloak-realm-init: realm подготовлен ($(wc -l < "$OUT") строк)"
