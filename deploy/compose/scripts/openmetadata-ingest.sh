#!/usr/bin/env bash
# Запускает сбор метаданных по всем конфигам из
# governance/openmetadata/ingestion в порядке номеров.
#
# Порядок обязателен, а не косметика: dbt-артефакты привязываются
# к таблицам, уже существующим в каталоге. Запусти dbt первым — и
# граф lineage окажется пустым, причём без единой ошибки в логе.
#
# Переменные в YAML подставляются здесь (envsubst), а не читаются
# самим OpenMetadata: часть конфигов содержит пароли, и готовых
# файлов с ними в репозитории нет.
set -uo pipefail

CONFIG_DIR=/governance/openmetadata/ingestion
WORK_DIR="$(mktemp -d)"
TOKEN_FILE=/token/ingestion-bot.jwt

trap 'rm -rf "${WORK_DIR}"' EXIT

if [[ ! -f "${TOKEN_FILE}" ]]; then
    echo "openmetadata-ingest: нет токена бота (${TOKEN_FILE})." >&2
    echo "Сначала поднимите профиль governance: make up-governance." >&2
    exit 1
fi

OM_BOT_TOKEN="$(cat "${TOKEN_FILE}")"
export OM_BOT_TOKEN
export OPENMETADATA_URL="${OPENMETADATA_URL:-http://openmetadata:8585/api}"

# Какие источники собирать. Пустая строка — все: на полном прогоне
# это правильное поведение, а точечный список нужен, когда
# пересобрали только dbt.
SELECTED="${INGEST_SOURCES:-}"

should_run() {
    local name="$1"
    [[ -z "${SELECTED}" ]] && return 0
    for wanted in ${SELECTED}; do
        [[ "${name}" == *"${wanted}"* ]] && return 0
    done
    return 1
}

failed=()
skipped=()
succeeded=()

for config in "${CONFIG_DIR}"/*.yaml; do
    base="$(basename "${config}" .yaml)"
    # Имя источника без номера: номер нужен только для порядка.
    name="${base#*-}"

    if ! should_run "${name}"; then
        continue
    fi

    # dbt требует артефактов сборки. Их отсутствие — не ошибка
    # ingestion, а отсутствие шага dbt build, и сообщение должно
    # говорить именно это.
    if [[ "${name}" == "dbt" && ! -f /dbt/target/manifest.json ]]; then
        echo "openmetadata-ingest: пропускаю dbt — нет /dbt/target/manifest.json."
        echo "  Выполните make dbt-build, иначе lineage останется пустым."
        skipped+=("${name} (нет артефактов dbt)")
        continue
    fi

    rendered="${WORK_DIR}/${base}.yaml"
    envsubst < "${config}" > "${rendered}"

    echo ""
    echo "=== openmetadata-ingest: ${name}"
    if metadata ingest -c "${rendered}"; then
        succeeded+=("${name}")
    else
        # Не прерываем весь прогон: недоступный Trino (профиль lake
        # не поднят) не должен мешать собрать Citus и Kafka.
        echo "openmetadata-ingest: источник ${name} не собрался" >&2
        failed+=("${name}")
    fi
done

echo ""
echo "======================================================"
echo "Собрано: ${succeeded[*]:-—}"
[[ ${#skipped[@]} -gt 0 ]] && echo "Пропущено: ${skipped[*]}"
if [[ ${#failed[@]} -gt 0 ]]; then
    echo "Не собрано: ${failed[*]}"
    echo ""
    echo "Частые причины: не поднят профиль lake (Trino) или ai (MLflow)."
    echo "Точечный перезапуск: INGEST_SOURCES=\"trino dbt\" make ingest-metadata"
    exit 1
fi

echo "Все выбранные источники собраны."
echo "Назначаю домены на сервисы каталога."
python3 /governance/openmetadata/assign_domains.py
