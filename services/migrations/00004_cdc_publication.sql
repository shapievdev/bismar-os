-- +goose Up
-- +goose NO TRANSACTION
-- Публикация для Debezium.
--
-- Создаём её миграцией, а не автоматически коннектором
-- (publication.autocreate.mode=disabled в deploy/compose/conf/connect/*.json):
-- состав таблиц под CDC лежит в git и не зависит от порядка старта коннекторов.
--
-- REPLICA IDENTITY: у распределённых таблиц первичный ключ включает ключ
-- распределения, поэтому DEFAULT достаточно — Debezium получит ключ строки.
-- У outbox-таблиц уже выставлен FULL (миграция 00003).

ALTER TABLE customers  REPLICA IDENTITY DEFAULT;
ALTER TABLE orders     REPLICA IDENTITY DEFAULT;
ALTER TABLE order_items REPLICA IDENTITY DEFAULT;
ALTER TABLE products   REPLICA IDENTITY DEFAULT;
ALTER TABLE stock      REPLICA IDENTITY DEFAULT;
ALTER TABLE sales_plan REPLICA IDENTITY DEFAULT;

-- Публикация outbox-таблиц: читается коннектором bismar-outbox.
CREATE PUBLICATION bismar_outbox_pub FOR TABLE orders_outbox, stock_outbox;

-- Публикация бизнес-таблиц: читается коннектором bismar-cdc и даёт топики cdc.*,
-- из которых Flink строит bronze-слой Iceberg и обогащение заказов.
CREATE PUBLICATION bismar_cdc_pub FOR TABLE
    customers,
    orders,
    order_items,
    products,
    stock,
    -- План продаж нужен витрине «выполнение плана»: без него метрика
    -- считалась бы в двух местах — в Postgres и в ClickHouse.
    sales_plan;

-- +goose Down
DROP PUBLICATION IF EXISTS bismar_cdc_pub;
DROP PUBLICATION IF EXISTS bismar_outbox_pub;
