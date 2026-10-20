#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
if command -v ruff >/dev/null 2>&1; then
  ruff check ml data/orchestration scripts governance
  ruff format --check ml data/orchestration scripts governance
elif command -v uvx >/dev/null 2>&1; then
  uvx ruff@0.17.1 check ml data/orchestration scripts governance
  uvx ruff@0.17.1 format --check ml data/orchestration scripts governance
else
  echo "  (ruff не установлен — пропущено; в CI ставится из requirements-dev.txt)"
fi
