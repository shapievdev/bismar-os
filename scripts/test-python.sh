#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
if ! command -v pytest >/dev/null 2>&1; then
  echo "  (pytest не установлен — пропущено)"
  exit 0
fi
pytest -q ml data/orchestration scripts/tests
