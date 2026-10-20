#!/usr/bin/env bash
# Apply the Feast repo and materialise features into the online store.
#
# Run after dbt has built the gold layer: materialisation reads
# gold.gld_*_features_daily from Trino and writes the latest row per
# entity into Valkey. Without it, /predict answers "no features for this
# SKU" — which is the correct answer, not a bug.
set -euo pipefail

REPO_PATH="${FEAST_REPO_PATH:-/app/feature_repo}"

"$(dirname "$0")/feast-render.sh"

cd "${REPO_PATH}"

echo "feast: применяю определения признаков"
feast apply

# materialize-incremental доводит online store до указанного момента,
# начиная с того, на чём остановился прошлый запуск (а при первом
# запуске — на TTL назад от конца). Полная materialize за всю историю
# перезаписала бы те же ключи 730 раз: в online store хранится только
# последнее значение по сущности.
END_TS="$(date -u +%Y-%m-%dT%H:%M:%S)"
echo "feast: материализация до ${END_TS}"
feast materialize-incremental "${END_TS}"

echo "feast: готово. Проверка:"
feast feature-views list
