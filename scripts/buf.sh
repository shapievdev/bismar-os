#!/usr/bin/env bash
# Запуск buf: локальный бинарник, если есть; иначе официальный образ bufbuild/buf.
set -euo pipefail
BUF_VERSION="1.74.0"
if command -v buf >/dev/null 2>&1; then
  exec buf "$@"
fi
if ! command -v docker >/dev/null 2>&1; then
  echo "buf не установлен и docker недоступен — пропускаю: buf $*" >&2
  exit 0
fi
exec docker run --rm -v "$PWD:/workspace" -w /workspace \
  "bufbuild/buf:${BUF_VERSION}" "$@"
