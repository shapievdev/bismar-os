#!/bin/sh
# Создаёт namespace Temporal и служит readiness-барьером для воркеров:
# сервисы зависят от успешного завершения этого контейнера, поэтому
# не стартуют до готовности frontend.
#
# Отдельный контейнер нужен потому, что в образе temporalio/server нет CLI,
# а namespace можно создать только после подъёма frontend.
set -eu

ADDR="${TEMPORAL_ADDRESS:-temporal:7233}"
NS="${TEMPORAL_NAMESPACE:-bismar}"

echo "temporal-namespace: ждём frontend ${ADDR}"
i=0
while [ "$i" -lt 90 ]; do
    if temporal --address "${ADDR}" operator cluster health >/dev/null 2>&1; then
        echo "temporal-namespace: frontend готов"
        break
    fi
    i=$((i + 1))
    sleep 2
done

if ! temporal --address "${ADDR}" operator cluster health >/dev/null 2>&1; then
    echo "temporal-namespace: frontend ${ADDR} не поднялся за 180 с" >&2
    exit 1
fi

if temporal --address "${ADDR}" operator namespace describe "${NS}" >/dev/null 2>&1; then
    echo "temporal-namespace: namespace ${NS} уже есть"
else
    echo "temporal-namespace: создаю namespace ${NS}"
    temporal --address "${ADDR}" operator namespace create \
        --retention "${TEMPORAL_RETENTION:-72h}" "${NS}"
fi

echo "temporal-namespace: готово"
