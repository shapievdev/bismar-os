#!/usr/bin/env bash
# Намеренно портит данные, чтобы увидеть, кто это заметит.
#
# Смысл не в порче, а в проверке того, что проверки работают. Три
# независимых механизма должны увидеть ОДНО И ТО ЖЕ нарушение:
#
#   1. контракт данных на источнике   (make check-contracts)
#   2. dbt-тест на витрине            (make dbt-build)
#   3. Flink-джоба аномалий в потоке  (топик bismar.alerts)
#
# Если нарушение видит только один из трёх, «качество данных»
# в окружении означает три разных вещи — и на вопрос «данные
# в порядке?» нет одного ответа.
#
# Порча обратима: scripts/break-data.sh --restore возвращает всё как было,
# значения сохраняются в таблицу bismar_break_data_backup. Порча без
# возможности откатиться — это не тест, а инцидент.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_DIR="$ROOT/deploy/compose"
COMPOSE=(docker compose --project-directory "$COMPOSE_DIR" -f "$COMPOSE_DIR/docker-compose.yml")

if [[ -f "$ROOT/.env" ]]; then
    set -a
    # shellcheck disable=SC1091
    . "$ROOT/.env"
    set +a
fi

MODE="${1:-break}"

pg() {
    "${COMPOSE[@]}" exec -T -e PGPASSWORD="${POSTGRES_PASSWORD}" citus-coordinator \
        psql -v ON_ERROR_STOP=1 -tAq -h localhost \
        -U "${POSTGRES_USER}" -d "${POSTGRES_DB}" -c "$1" | tr -d '\r'
}

if ! "${COMPOSE[@]}" ps --services --filter status=running 2>/dev/null | grep -qx citus-coordinator; then
    echo "break-data: citus-coordinator не запущен. Поднимите профиль core." >&2
    exit 1
fi

ensure_backup_table() {
    pg "
        CREATE TABLE IF NOT EXISTS bismar_break_data_backup (
            kind        text        NOT NULL,
            key1        text        NOT NULL,
            key2        text        NOT NULL DEFAULT '',
            old_value   bigint,
            broken_at   timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (kind, key1, key2)
        )" >/dev/null
}

#######################################################################
# Восстановление
#######################################################################
if [[ "$MODE" == "--restore" ]]; then
    ensure_backup_table
    pending="$(pg "SELECT count(*) FROM bismar_break_data_backup")"
    if [[ "$pending" == "0" ]]; then
        echo "break-data: нечего восстанавливать"
        exit 0
    fi

    echo "break-data: восстанавливаю ${pending} значений"

    pg "
        UPDATE stock s
        SET quantity = b.old_value, updated_at = now()
        FROM bismar_break_data_backup b
        WHERE b.kind = 'stock.quantity'
          AND s.warehouse_id = b.key1 AND s.sku = b.key2" >/dev/null

    pg "
        UPDATE orders o
        SET total_minor = b.old_value, updated_at = now()
        FROM bismar_break_data_backup b
        WHERE b.kind = 'orders.total_minor' AND o.order_id = b.key1" >/dev/null

    pg "
        UPDATE order_items i
        SET quantity = b.old_value
        FROM bismar_break_data_backup b
        WHERE b.kind = 'order_items.quantity'
          AND i.order_id = b.key1 AND i.line_no = b.key2::int" >/dev/null

    pg "DELETE FROM bismar_break_data_backup" >/dev/null
    echo "break-data: данные восстановлены."
    echo "  Витрины пересоберите: make dbt-build (CDC подхватит правки сам)."
    exit 0
fi

#######################################################################
# Порча
#######################################################################
ensure_backup_table

existing="$(pg "SELECT count(*) FROM bismar_break_data_backup")"
if [[ "$existing" != "0" ]]; then
    echo "break-data: данные уже испорчены (${existing} записей в бэкапе)." >&2
    echo "Сначала восстановите: scripts/break-data.sh --restore" >&2
    exit 1
fi

echo "break-data: порчу данные в трёх местах"
echo ""

# --- 1. Отрицательный остаток ------------------------------------------
# Нарушает: контракт stock.yaml (quantity >= 0 и quantity - reserved >= 0),
# dbt-тест на fct_stock_current, Flink-джобу StockAnomalies.
#
# Выбрана позиция с продажами, а не произвольная: иначе Flink-джоба
# не увидит по ней события и аномалия не всплывёт в потоке.
BROKEN_STOCK="$(pg "
    WITH target AS (
        SELECT s.warehouse_id, s.sku, s.quantity
        FROM stock s
        WHERE s.quantity > 0
          AND EXISTS (SELECT 1 FROM order_items i WHERE i.sku = s.sku)
        ORDER BY s.sku
        LIMIT 1
    )
    INSERT INTO bismar_break_data_backup (kind, key1, key2, old_value)
    SELECT 'stock.quantity', warehouse_id, sku, quantity FROM target
    RETURNING key1 || '/' || key2")"

if [[ -z "$BROKEN_STOCK" ]]; then
    echo "break-data: не нашёл подходящий остаток. Выполните make seed." >&2
    exit 1
fi

pg "
    UPDATE stock s
    SET quantity = -42, updated_at = now()
    FROM bismar_break_data_backup b
    WHERE b.kind = 'stock.quantity'
      AND s.warehouse_id = b.key1 AND s.sku = b.key2" >/dev/null

echo "  1. Отрицательный остаток: ${BROKEN_STOCK} → quantity = -42"
echo "     Ждут срабатывания: контракт stock.yaml, dbt-тест"
echo "     fct_stock_current, Flink StockAnomaliesJob → bismar.alerts"

# --- 2. Сумма заказа не равна сумме позиций ----------------------------
# Нарушает: контракт orders.yaml (главная проверка согласованности)
# и сверку «заказы Citus против витрины ClickHouse».
#
# Это самая показательная порча: все проверки по отдельности проходят
# (сумма положительная, позиции на месте, статусы валидны), а данные
# при этом противоречивы. Такое не ловится проверкой одного поля.
BROKEN_ORDER="$(pg "
    WITH target AS (
        SELECT o.order_id, o.total_minor
        FROM orders o
        WHERE NOT o.is_deleted
          AND o.status IN ('CONFIRMED', 'SHIPPED')
          AND o.total_minor > 100000
        ORDER BY o.created_at DESC
        LIMIT 1
    )
    INSERT INTO bismar_break_data_backup (kind, key1, old_value)
    SELECT 'orders.total_minor', order_id, total_minor FROM target
    RETURNING key1")"

if [[ -z "$BROKEN_ORDER" ]]; then
    echo "break-data: не нашёл подходящий заказ. Выполните make seed." >&2
    exit 1
fi

pg "
    UPDATE orders
    SET total_minor = total_minor + 777777, updated_at = now()
    WHERE order_id = '${BROKEN_ORDER}'" >/dev/null

echo ""
echo "  2. Сумма заказа ≠ сумма позиций: ${BROKEN_ORDER} (+7777,77 ₽)"
echo "     Ждут срабатывания: контракт orders.yaml (consistency),"
echo "     сверка orders-citus-vs-clickhouse"

# --- 3. Нулевое количество в позиции -----------------------------------
# Нарушает: контракт orders.yaml (quantity > 0) и dbt-тест на
# slv_order_items. Порча «тихая»: позиция остаётся, выручка по ней
# становится нулевой, и в отчёте это выглядит как товар, который
# продали в количестве ноль.
BROKEN_ITEM="$(pg "
    WITH target AS (
        SELECT i.order_id, i.line_no, i.quantity
        FROM order_items i
        JOIN orders o ON o.order_id = i.order_id AND o.customer_id = i.customer_id
        WHERE i.quantity > 0 AND NOT i.is_deleted
          AND o.order_id <> '${BROKEN_ORDER}'
        ORDER BY i.order_id DESC
        LIMIT 1
    )
    INSERT INTO bismar_break_data_backup (kind, key1, key2, old_value)
    SELECT 'order_items.quantity', order_id, line_no::text, quantity FROM target
    RETURNING key1 || '#' || key2")"

if [[ -n "$BROKEN_ITEM" ]]; then
    pg "
        UPDATE order_items i
        SET quantity = 0
        FROM bismar_break_data_backup b
        WHERE b.kind = 'order_items.quantity'
          AND i.order_id = b.key1 AND i.line_no = b.key2::int" >/dev/null
    echo ""
    echo "  3. Нулевое количество в позиции: ${BROKEN_ITEM}"
    echo "     Ждут срабатывания: контракт orders.yaml (validity),"
    echo "     dbt-тест slv_order_items"
fi

cat <<'HINT'

======================================================================
Данные испорчены. Теперь проверьте, что это кто-нибудь заметил:

  make check-contracts    # должен упасть с кодом 1 и перечислить
                          # нарушения на источнике

  make dbt-build          # dbt-тесты на витринах должны упасть

  docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka:9092 --topic bismar.alerts \
    --from-beginning --timeout-ms 20000
                          # Flink должен был прислать алерт
                          # negative_stock (нужен профиль stream)

  make smoke-governance   # проверяет всё перечисленное одной командой

Вернуть как было:

  scripts/break-data.sh --restore && make dbt-build
======================================================================
HINT
