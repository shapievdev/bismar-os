-- +goose Up
-- Распределённые таблицы.
--
-- customers, orders и order_items распределены по одному ключу (customer_id)
-- и попадают в одну colocation-группу: заказ, его позиции и сам клиент лежат
-- на одном узле, поэтому join между ними — локальный.
--
-- stock и stock_ledger распределены по warehouse_id: операции со складом
-- идут по складу, а не по клиенту.

CREATE TABLE customers (
    customer_id  text        NOT NULL,
    name         text        NOT NULL,
    inn          text,
    manager_id   text        NOT NULL,
    region       text        NOT NULL,
    -- Спецусловия клиента: процент скидки в базисных пунктах (100 = 1 %).
    discount_bp  int         NOT NULL DEFAULT 0 CHECK (discount_bp BETWEEN 0 AND 10000),
    is_active    boolean     NOT NULL DEFAULT true,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (customer_id)
);

CREATE TABLE orders (
    order_id      text        NOT NULL,
    customer_id   text        NOT NULL,
    manager_id    text        NOT NULL,
    region        text        NOT NULL,
    warehouse_id  text        NOT NULL,
    status        text        NOT NULL
        CHECK (status IN ('NEW', 'RESERVED', 'AWAITING_APPROVAL', 'CONFIRMED', 'SHIPPED', 'CANCELLED')),
    total_minor   bigint      NOT NULL CHECK (total_minor >= 0),
    workflow_id   text,
    -- Ключ идемпотентности от клиента: повторная отправка формы не создаёт
    -- второй заказ. Уникальность в рамках клиента, а значит в рамках шарда.
    idempotency_key text,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (customer_id, order_id)
);

CREATE UNIQUE INDEX orders_idempotency_idx
    ON orders (customer_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX orders_status_created_idx ON orders (status, created_at DESC);
CREATE INDEX orders_manager_created_idx ON orders (manager_id, created_at DESC);

CREATE TABLE order_items (
    order_id     text   NOT NULL,
    customer_id  text   NOT NULL,
    line_no      int    NOT NULL,
    sku          text   NOT NULL,
    quantity     bigint NOT NULL CHECK (quantity > 0),
    price_minor  bigint NOT NULL CHECK (price_minor >= 0),
    cost_minor   bigint NOT NULL CHECK (cost_minor >= 0),
    PRIMARY KEY (customer_id, order_id, line_no)
);

CREATE TABLE stock (
    warehouse_id text        NOT NULL,
    sku          text        NOT NULL,
    quantity     bigint      NOT NULL DEFAULT 0,
    reserved     bigint      NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (warehouse_id, sku)
);

-- Журнал движений остатков. Append-only: строки не меняются и не удаляются.
-- Это же журнал живёт за интерфейсом в stock-svc, и в профиле ydb вместо
-- этой таблицы используется YDB (см. services/stock-svc/internal/ledger).
CREATE TABLE stock_ledger (
    movement_id   text        NOT NULL,
    warehouse_id  text        NOT NULL,
    sku           text        NOT NULL,
    movement_type text        NOT NULL
        CHECK (movement_type IN ('RECEIPT', 'RESERVE', 'RELEASE', 'SHIPMENT', 'ADJUSTMENT')),
    quantity      bigint      NOT NULL,
    order_id      text,
    occurred_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (warehouse_id, movement_id)
);

CREATE INDEX stock_ledger_sku_time_idx ON stock_ledger (sku, occurred_at DESC);

-- Резервы: нужны, чтобы ReleaseStock был идемпотентным и знал, что отпускать.
CREATE TABLE stock_reservations (
    reservation_id  text        NOT NULL,
    warehouse_id    text        NOT NULL,
    order_id        text        NOT NULL,
    status          text        NOT NULL
        CHECK (status IN ('ACTIVE', 'RELEASED', 'CONSUMED')),
    idempotency_key text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (warehouse_id, reservation_id)
);

CREATE UNIQUE INDEX stock_reservations_idempotency_idx
    ON stock_reservations (warehouse_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE TABLE stock_reservation_lines (
    reservation_id text   NOT NULL,
    warehouse_id   text   NOT NULL,
    sku            text   NOT NULL,
    quantity       bigint NOT NULL CHECK (quantity > 0),
    PRIMARY KEY (warehouse_id, reservation_id, sku)
);

SELECT create_distributed_table('customers', 'customer_id');
SELECT create_distributed_table('orders', 'customer_id', colocate_with => 'customers');
SELECT create_distributed_table('order_items', 'customer_id', colocate_with => 'customers');

SELECT create_distributed_table('stock', 'warehouse_id');
SELECT create_distributed_table('stock_ledger', 'warehouse_id', colocate_with => 'stock');
SELECT create_distributed_table('stock_reservations', 'warehouse_id', colocate_with => 'stock');
SELECT create_distributed_table('stock_reservation_lines', 'warehouse_id', colocate_with => 'stock');

-- +goose Down
DROP TABLE IF EXISTS stock_reservation_lines;
DROP TABLE IF EXISTS stock_reservations;
DROP TABLE IF EXISTS stock_ledger;
DROP TABLE IF EXISTS stock;
DROP TABLE IF EXISTS order_items;
DROP TABLE IF EXISTS orders;
DROP TABLE IF EXISTS customers;
