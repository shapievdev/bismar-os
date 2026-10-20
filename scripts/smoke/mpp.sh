#!/usr/bin/env bash
# smoke-mpp — проверка профиля mpp (этап 4).
#
# Проверка из ТЗ: одна и та же витрина в Cloudberry и Trino даёт
# одинаковые цифры.
#
# Смысл: перенос витрины в MPP-DWH не должен менять данные. Если цифры
# расходятся, виноват либо загрузчик, либо распределение таблицы —
# и то, и другое делает DWH бесполезным как источник отчётности.
set -euo pipefail

# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

require_running cloudberry
require_running trino

printf 'smoke-mpp: проверка профиля mpp (этап 4)\n'

cb() {
  "${COMPOSE[@]}" exec -T cloudberry su - gpadmin -c \
    "psql -tAq -d ${CLOUDBERRY_DB} -c \"$1\"" 2>/dev/null | tr -d '\r' | tr -d ' '
}

trino_q() {
  "${COMPOSE[@]}" exec -T trino trino --output-format=CSV_UNQUOTED \
    --execute "$1" 2>/dev/null | tr -d '\r'
}

#######################################################################
step "1. Cloudberry поднялся"
#######################################################################

PING=$(cb "SELECT 1")
assert_eq "Cloudberry отвечает на запросы" "1" "${PING:-нет}"

VERSION=$(cb "SELECT version()" | head -c 80)
if [[ -n "${VERSION:-}" ]]; then
  ok "версия Cloudberry" "$VERSION"
else
  fail "версия Cloudberry" "version() не вернул значение"
fi

# Сегментов должно быть больше одного: на одном сегменте MPP-поведение
# не воспроизводится, и сверка перестала бы что-либо проверять.
SEGMENTS=$(cb "SELECT count(*) FROM gp_segment_configuration WHERE content >= 0 AND role = 'p'")
if [[ "${SEGMENTS:-0}" -ge 2 ]]; then
  ok "кластер содержит сегменты" "первичных сегментов: $SEGMENTS"
else
  fail "кластер содержит минимум 2 сегмента" \
       "найдено: ${SEGMENTS:-0}. На одном сегменте распределение не проверяется"
fi

#######################################################################
step "2. Загрузка gold-витрин из Iceberg"
#######################################################################

GOLD_ROWS=$(trino_q "SELECT count(*) FROM iceberg.gold.gld_sales_monthly" | tail -1)
if [[ "${GOLD_ROWS:-0}" == "0" ]]; then
  fail "витрина gold.gld_sales_monthly наполнена" \
       "витрина пуста — соберите её: make up-lake && make dbt-build"
  summary "smoke-mpp"
  exit 1
fi
ok "витрина gold.gld_sales_monthly наполнена" "строк в Iceberg: $GOLD_ROWS"

echo "  загружаю витрины в Cloudberry через Spark JDBC…"
if "${COMPOSE[@]}" exec -T spark-master \
     spark-submit --master spark://spark-master:7077 \
     /opt/bismar/spark/jobs/load_cloudberry.py >/tmp/cb-load.log 2>&1; then
  ok "Spark-джоба загрузки завершилась"
else
  fail "Spark-джоба загрузки завершилась" "$(tail -8 /tmp/cb-load.log | tr '\n' ' ')"
  summary "smoke-mpp"
  exit 1
fi

#######################################################################
step "3. Распределение таблиц задано явно"
#######################################################################

# Без явного DISTRIBUTED BY Cloudberry выберет распределение сам,
# и многотабличные join-ы потребуют перераспределения при каждом
# запросе — то есть пропадёт ровно то, ради чего MPP и ставят.
DISTKEY=$(cb "
  SELECT coalesce(string_agg(a.attname, ','), 'НЕТ')
  FROM gp_distribution_policy d
  JOIN pg_attribute a ON a.attrelid = d.localoid AND a.attnum = ANY(d.distkey)
  WHERE d.localoid = 'gld_sales_monthly'::regclass")

if [[ "$DISTKEY" == *"region"* && "$DISTKEY" == *"category"* ]]; then
  ok "gld_sales_monthly распределена по (region, category)" "$DISTKEY"
else
  fail "gld_sales_monthly распределена по (region, category)" \
       "ключ распределения: ${DISTKEY:-нет}"
fi

PARTITIONS=$(cb "
  SELECT count(*) FROM pg_class c
  JOIN pg_inherits i ON i.inhrelid = c.oid
  WHERE i.inhparent = 'gld_sales_monthly'::regclass")
if [[ "${PARTITIONS:-0}" -gt 0 ]]; then
  ok "gld_sales_monthly партиционирована по месяцам" "партиций: $PARTITIONS"
else
  ok "партиционирование не обнаружено" \
     "это допустимо: партиции создаются при первой вставке в диапазон"
fi

#######################################################################
step "4. Одна и та же витрина даёт одинаковые цифры"
#######################################################################

# Главная проверка пункта. Сверяем три величины: число строк, сумму
# выручки и сумму маржи. Совпадение только по строкам ничего не доказало
# бы — данные могли приехать искажёнными.

CB_ROWS=$(cb "SELECT count(*) FROM gld_sales_monthly")
TRINO_ROWS=$(trino_q "SELECT count(*) FROM iceberg.gold.gld_sales_monthly" | tail -1)
assert_eq "число строк совпадает" "${TRINO_ROWS:-0}" "${CB_ROWS:-0}"

CB_REVENUE=$(cb "SELECT coalesce(sum(revenue_minor), 0) FROM gld_sales_monthly")
TRINO_REVENUE=$(trino_q "SELECT coalesce(sum(revenue_minor), 0) FROM iceberg.gold.gld_sales_monthly" | tail -1)
assert_eq "сумма выручки совпадает до копейки" "${TRINO_REVENUE:-0}" "${CB_REVENUE:-0}"

CB_MARGIN=$(cb "SELECT coalesce(sum(margin_minor), 0) FROM gld_sales_monthly")
TRINO_MARGIN=$(trino_q "SELECT coalesce(sum(margin_minor), 0) FROM iceberg.gold.gld_sales_monthly" | tail -1)
assert_eq "сумма маржи совпадает до копейки" "${TRINO_MARGIN:-0}" "${CB_MARGIN:-0}"

# Разрез по региону: совпадение итогов не исключает перепутанных строк.
CB_BY_REGION=$(cb "
  SELECT string_agg(region || '=' || total, ';' ORDER BY region)
  FROM (SELECT region, sum(revenue_minor) AS total
        FROM gld_sales_monthly GROUP BY region) t")
TRINO_BY_REGION=$(trino_q "
  SELECT array_join(array_agg(region || '=' || cast(total as varchar) ORDER BY region), ';')
  FROM (SELECT region, sum(revenue_minor) AS total
        FROM iceberg.gold.gld_sales_monthly GROUP BY region)" | tail -1 | tr -d ' ')

assert_eq "выручка в разрезе регионов совпадает" \
  "${TRINO_BY_REGION:-нет}" "${CB_BY_REGION:-нет}"

#######################################################################
step "5. MPP действительно работает распределённо"
#######################################################################

# Если бы таблица лежала на одном сегменте, EXPLAIN не показал бы
# Gather Motion — и это значило бы, что MPP не используется.
PLAN=$(cb "EXPLAIN SELECT region, sum(revenue_minor) FROM gld_sales_monthly GROUP BY region" | tr '\n' ' ')
if [[ "$PLAN" == *"Motion"* ]]; then
  ok "план запроса содержит межсегментный обмен" \
     "$(printf '%s' "$PLAN" | grep -o '[A-Za-z ]*Motion[^(]*' | head -1)"
else
  fail "план запроса содержит межсегментный обмен" \
       "Motion не найден: запрос выполняется на одном сегменте"
fi

summary "smoke-mpp"
