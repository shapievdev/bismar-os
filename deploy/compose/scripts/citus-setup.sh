#!/usr/bin/env bash
# Регистрирует воркеры в координаторе Citus. Идемпотентно.
set -euo pipefail

COORD=citus-coordinator
WORKERS=("citus-worker-1")
PSQL=(psql -v ON_ERROR_STOP=1 -h "$COORD" -U "$POSTGRES_USER" -d "$POSTGRES_DB")

echo "citus-setup: ждём координатор"
for _ in $(seq 1 60); do
    if "${PSQL[@]}" -tAc "select 1" >/dev/null 2>&1; then break; fi
    sleep 2
done

# Координатор должен знать свой адрес — иначе reference-таблицы
# не реплицируются, а локальные таблицы не участвуют в распределённых
# транзакциях (а на этом держится transactional outbox).
echo "citus-setup: регистрирую координатор"
"${PSQL[@]}" -tAc "SELECT citus_set_coordinator_host('${COORD}', 5432)" >/dev/null

for w in "${WORKERS[@]}"; do
    echo "citus-setup: ждём воркер ${w}"
    for _ in $(seq 1 60); do
        if PGPASSWORD="$PGPASSWORD" psql -h "$w" -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
             -tAc "select 1" >/dev/null 2>&1; then break; fi
        sleep 2
    done

    existing=$("${PSQL[@]}" -tAc \
        "SELECT count(*) FROM pg_dist_node WHERE nodename = '${w}'")
    if [ "$existing" != "0" ]; then
        echo "citus-setup: воркер ${w} уже зарегистрирован"
        continue
    fi
    echo "citus-setup: добавляю воркер ${w}"
    "${PSQL[@]}" -tAc "SELECT citus_add_node('${w}', 5432)" >/dev/null
done

echo "citus-setup: состав кластера"
"${PSQL[@]}" -c "SELECT nodeid, nodename, nodeport, noderole, isactive FROM pg_dist_node ORDER BY nodeid"
echo "citus-setup: готово"
