#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
if command -v ruff >/dev/null 2>&1; then
  ruff check ml data/orchestration
  ruff format --check ml data/orchestration
elif command -v uvx >/dev/null 2>&1; then
  uvx ruff@0.15.1 check ml data/orchestration
  uvx ruff@0.15.1 format --check ml data/orchestration
else
  echo "  (ruff не установлен — пропущено; в CI ставится из requirements-dev.txt)"
fi
