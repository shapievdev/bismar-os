#!/bin/sh
# Создаёт Temporal Schedule для утренней сводки ИИ-директоров.
#
# Расписание создаётся на ПАУЗЕ. Причина та же, по которой расписания
# Dagster выключены по умолчанию: окружение поднимают, чтобы посмотреть
# на него, и агентный цикл, стартующий сам по таймеру, тратил бы токены
# и место в логах без запроса. Запуск — одной командой:
#
#   make schedule-resume
#
# или вручную:
#   temporal schedule trigger --schedule-id daily-director-summary
set -eu

ADDR="${TEMPORAL_ADDRESS:-temporal:7233}"
NS="${TEMPORAL_NAMESPACE:-bismar}"
QUEUE="${AI_TASK_QUEUE:-bismar-ai}"
SCHEDULE_ID="daily-director-summary"
# 07:00 по времени компании: сводка должна быть готова до начала дня.
CRON="${DAILY_SUMMARY_CRON:-0 7 * * *}"
TZ_NAME="${DAILY_SUMMARY_TZ:-Europe/Moscow}"

echo "temporal-schedules: ждём frontend ${ADDR}"
i=0
while [ "$i" -lt 60 ]; do
    if temporal --address "${ADDR}" operator cluster health >/dev/null 2>&1; then
        break
    fi
    i=$((i + 1))
    sleep 2
done

if ! temporal --address "${ADDR}" operator cluster health >/dev/null 2>&1; then
    echo "temporal-schedules: frontend ${ADDR} не поднялся за 120 с" >&2
    exit 1
fi

if temporal --address "${ADDR}" --namespace "${NS}" \
    schedule describe --schedule-id "${SCHEDULE_ID}" >/dev/null 2>&1; then
    echo "temporal-schedules: расписание ${SCHEDULE_ID} уже есть"
    exit 0
fi

echo "temporal-schedules: создаю ${SCHEDULE_ID} (${CRON} ${TZ_NAME}), на паузе"
temporal --address "${ADDR}" --namespace "${NS}" schedule create \
    --schedule-id "${SCHEDULE_ID}" \
    --cron "${CRON}" \
    --time-zone "${TZ_NAME}" \
    --workflow-id "daily-director-summary" \
    --workflow-type "DailyDirectorSummary" \
    --task-queue "${QUEUE}" \
    --input '{}' \
    --paused \
    --overlap-policy skip \
    --catchup-window 1h

# overlap-policy skip: если предыдущая сводка ещё считается, вторую
# запускать нечего — результат будет тот же, а токены израсходуются дважды.
# catchup-window 1h: сводка, опоздавшая на сутки, никому не нужна;
# нагонять пропущенные запуски за выключенный на неделю ноутбук — вред.

echo "temporal-schedules: готово. Включить: make schedule-resume"
