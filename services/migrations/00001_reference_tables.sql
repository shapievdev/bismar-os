-- +goose Up
-- Справочники. В Citus это reference-таблицы: они целиком реплицируются
-- на все узлы, поэтому join справочника с распределённой таблицей выполняется
-- локально на воркере, без сетевого обмена.

CREATE TABLE managers (
    manager_id  text        PRIMARY KEY,
    full_name   text        NOT NULL,
    region      text        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE warehouses (
    warehouse_id text        PRIMARY KEY,
    name         text        NOT NULL,
    region       text        NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE products (
    sku         text        PRIMARY KEY,
    name        text        NOT NULL,
    category    text        NOT NULL,
    -- Цена и себестоимость в копейках: int вместо numeric исключает
    -- расхождения при округлении между Postgres, ClickHouse и Protobuf.
    price_minor bigint      NOT NULL CHECK (price_minor >= 0),
    cost_minor  bigint      NOT NULL CHECK (cost_minor >= 0),
    unit        text        NOT NULL DEFAULT 'шт',
    is_active   boolean     NOT NULL DEFAULT true,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX products_category_idx ON products (category) WHERE is_active;

CREATE TABLE sales_plan (
    plan_id      bigserial   PRIMARY KEY,
    period_month date        NOT NULL,
    region       text        NOT NULL,
    category     text        NOT NULL,
    manager_id   text        REFERENCES managers (manager_id),
    plan_minor   bigint      NOT NULL CHECK (plan_minor >= 0),
    created_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (period_month, region, category, manager_id)
);

SELECT create_reference_table('managers');
SELECT create_reference_table('warehouses');
SELECT create_reference_table('products');
SELECT create_reference_table('sales_plan');

-- +goose Down
DROP TABLE IF EXISTS sales_plan;
DROP TABLE IF EXISTS products;
DROP TABLE IF EXISTS warehouses;
DROP TABLE IF EXISTS managers;
