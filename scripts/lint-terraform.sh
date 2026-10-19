#!/usr/bin/env bash
# terraform fmt -check + validate по обоим модулям.
#
# `validate` требует скачивания провайдеров из registry.terraform.io.
# Если реестр недоступен (офлайн-сборка, закрытый контур), скрипт выполняет
# только `fmt -check` и печатает предупреждение, а не падает молча.
# В CI реестр доступен, и job lint:terraform запускает обе проверки — там
# пропуск невозможен.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TF_VERSION="1.16.6"

run_tf() {
  if command -v terraform >/dev/null 2>&1; then
    terraform "$@"
  elif command -v docker >/dev/null 2>&1; then
    docker run --rm -v "$ROOT:/work" -w "/work${PWD#"$ROOT"}" \
      "hashicorp/terraform:${TF_VERSION}" "$@"
  else
    return 127
  fi
}

cd "$ROOT"

if ! run_tf version >/dev/null 2>&1; then
  echo "  (terraform и docker недоступны — lint-tf пропущен)"
  exit 0
fi

echo "--- terraform fmt -check -recursive infra/terraform"
run_tf fmt -check -recursive infra/terraform
echo "✔ terraform fmt"

registry_reachable() {
  curl -sS --max-time 10 -o /dev/null \
    https://registry.terraform.io/.well-known/terraform.json 2>/dev/null
}

if ! registry_reachable; then
  echo "⚠ registry.terraform.io недоступен — terraform validate пропущен."
  echo "  fmt проверен. validate обязательно прогоняется в CI (job lint:terraform)."
  exit 0
fi

for dir in infra/terraform/local infra/terraform/cloud; do
  echo "--- terraform validate: $dir"
  (
    cd "$ROOT/$dir"
    run_tf init -backend=false -input=false >/dev/null
    run_tf validate
  )
done
echo "✔ terraform validate"
