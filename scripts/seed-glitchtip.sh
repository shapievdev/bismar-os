#!/usr/bin/env bash
# Создаёт организацию и проект в GlitchTip и выводит DSN.
#
# Зачем отдельный шаг: DSN существует только после создания проекта, а проект
# нельзя создать до первого запуска GlitchTip. Поэтому SENTRY_DSN в .env
# по умолчанию пуст, а Sentry SDK в сервисах работает в no-op — см.
# docs/adr/0008-glitchtip-instead-of-sentry.md.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_DIR="$ROOT/deploy/compose"
COMPOSE=(docker compose --project-directory "$COMPOSE_DIR" -f "$COMPOSE_DIR/docker-compose.yml")

set -a
# shellcheck disable=SC1091
[[ -f "$ROOT/.env" ]] && . "$ROOT/.env"
set +a

ORG="${GLITCHTIP_ORG:-bismar}"
PROJECT="${GLITCHTIP_PROJECT:-ai-os}"
EMAIL="${GLITCHTIP_EMAIL:?нет GLITCHTIP_EMAIL}"
PASSWORD="${GLITCHTIP_PASSWORD:?нет GLITCHTIP_PASSWORD}"

echo "seed-glitchtip: создаю суперпользователя, организацию и проект"

# Всё делается через Django shell внутри контейнера: публичного API для
# первичной настройки у GlitchTip нет, а дёргать формы curl-ом хрупко.
DSN=$("${COMPOSE[@]}" exec -T \
  -e BOOTSTRAP_EMAIL="$EMAIL" \
  -e BOOTSTRAP_PASSWORD="$PASSWORD" \
  -e BOOTSTRAP_ORG="$ORG" \
  -e BOOTSTRAP_PROJECT="$PROJECT" \
  glitchtip ./manage.py shell -c '
import os
from django.contrib.auth import get_user_model
from organizations_ext.models import Organization
from projects.models import Project

User = get_user_model()
email = os.environ["BOOTSTRAP_EMAIL"]
password = os.environ["BOOTSTRAP_PASSWORD"]
org_name = os.environ["BOOTSTRAP_ORG"]
project_name = os.environ["BOOTSTRAP_PROJECT"]

user, created = User.objects.get_or_create(email=email, defaults={"is_superuser": True, "is_staff": True})
if created:
    user.set_password(password)
    user.is_superuser = True
    user.is_staff = True
    user.save()

org, _ = Organization.objects.get_or_create(name=org_name)
org.add_user(user)

project, _ = Project.objects.get_or_create(organization=org, name=project_name)
key = project.projectkey_set.first()
print(key.get_dsn())
' 2>/dev/null | tail -1 | tr -d '\r')

if [[ -z "$DSN" || "$DSN" != http* ]]; then
  echo "seed-glitchtip: не удалось получить DSN." >&2
  echo "  Создайте проект вручную: ${GLITCHTIP_DOMAIN:-http://localhost:8800}" >&2
  echo "  затем впишите DSN в .env как SENTRY_DSN и перезапустите сервисы." >&2
  exit 1
fi

echo
echo "seed-glitchtip: DSN получен."
echo
echo "  SENTRY_DSN=${DSN}"
echo
echo "Впишите эту строку в .env и перезапустите сервисы, чтобы Sentry SDK"
echo "перестал работать в no-op режиме:"
echo
echo "  make down && make up-core"
