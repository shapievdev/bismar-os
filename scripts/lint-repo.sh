#!/usr/bin/env bash
# Проверки репозитория, которые нельзя выразить стандартными линтерами:
#   1) запрет плавающих тегов образов (latest / без тега);
#   2) запрет секретов в манифестах и коде.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
fail=0

say() { printf '%s\n' "$*" >&2; }

# ---------- 1. latest ----------
latest_hits=$(grep -rnE '(image:[[:space:]]*[^#[:space:]]+:latest|FROM[[:space:]]+[^ ]+:latest|:latest["'"'"']?[[:space:]]*$)' \
  --include='*.yml' --include='*.yaml' --include='*.tf' --include='Dockerfile*' \
  --exclude-dir=.git --exclude-dir=node_modules . 2>/dev/null || true)
if [[ -n "$latest_hits" ]]; then
  say "✗ найден тег latest (запрещён правилом 2 ТЗ):"
  say "$latest_hits"
  fail=1
fi

# Образы вообще без тега в compose-файлах.
untagged=$(grep -rnE '^[[:space:]]*image:[[:space:]]*[a-z0-9./-]+[[:space:]]*$' \
  deploy/compose 2>/dev/null || true)
if [[ -n "$untagged" ]]; then
  say "✗ образ без тега:"
  say "$untagged"
  fail=1
fi

# ---------- 2. секреты ----------
# В k8s-манифестах и terraform не должно быть литеральных паролей:
# всё приходит из Vault через VaultStaticSecret.
#
# Разрешены только формы «значение приходит извне»:
#   - ссылки на Secret (secretKeyRef, existingSecret, secretName);
#   - ссылки на переменные terraform (var.x, local.x, data.*);
#   - плейсхолдеры __NAME__, которые подставляются при применении;
#   - ссылки Argo CD на ключ Secret'а ($oidc.keycloak.clientSecret).
secret_hits=$(grep -rniE '(password|secret|token|api[_-]?key)[[:space:]]*[:=][[:space:]]*["'"'"']?[A-Za-z0-9/+_.-]{8,}' \
  deploy/k8s infra/terraform 2>/dev/null \
  | grep -vE '(secretKeyRef|valueFrom|vaultAuthRef|secretName|_PASSWORD_FILE|existingSecret|description|variable |# )' \
  `# k8s_secret_password — способ оператора Altinity сослаться` \
  `# на Secret в формате namespace/name, а не значение пароля.` \
  | grep -vE 'k8s_secret_password' \
  | grep -vE '=[[:space:]]*(var|local|data|module)\.' \
  | grep -vE '__[A-Z_]+__' \
  | grep -vE '\$(oidc|[A-Za-z_]+)\.' \
  | grep -vE '\.md:' || true)
if [[ -n "$secret_hits" ]]; then
  say "✗ похоже на секрет в манифесте (должен приходить из Vault):"
  say "$secret_hits"
  fail=1
fi

# В конфигах compose секреты допускаются только как плейсхолдеры __NAME__
# или подстановки ${VAR}: реальные значения живут в .env.
conf_hits=$(grep -rniE '(password|secret|token|api[_-]?key)[[:space:]]*[:=][[:space:]]*["'"'"']?[A-Za-z0-9/+_.-]{8,}' \
  deploy/compose/conf observability data/cube 2>/dev/null \
  | grep -vE '__[A-Z_]+__' \
  | grep -vE '\$\{[A-Za-z_]+\}' \
  | grep -vE '(env\.|process\.env|secretKeyRef|_FILE|#|//|--)' \
  | grep -vE '\.md:' \
  `# not-needed — соглашение LiteLLM для бэкендов без авторизации` \
  `# (vLLM и заглушка). Клиентская библиотека требует непустой ключ,` \
  `# но проверять его некому. Исключение узкое: только это значение.` \
  | grep -vE 'api_key:[[:space:]]*"not-needed"' || true)
if [[ -n "$conf_hits" ]]; then
  say "✗ похоже на секрет в конфиге compose (значение должно приходить из .env):"
  say "$conf_hits"
  fail=1
fi

# .env не должен попадать в git.
if git ls-files --error-unmatch .env >/dev/null 2>&1; then
  say "✗ .env попал под контроль версий"
  fail=1
fi

[[ $fail -eq 0 ]] && echo "✔ lint-repo: тегов latest нет, секретов в манифестах нет"
exit $fail
