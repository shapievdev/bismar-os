-- TTL на сырой слой.
--
-- ClickHouse держит горячее окно в 90 дней; вся история — в Iceberg
-- (профиль lake). Это осознанный компромисс: витрины в ClickHouse можно
-- пересобрать из Iceberg Spark-джобой backfill, обратное неверно.
--
-- TTL ставится отдельным файлом, а не в CREATE TABLE, чтобы горизонт
-- менялся без пересоздания таблиц.

ALTER TABLE raw.orders
    MODIFY TTL created_at + INTERVAL 90 DAY;

ALTER TABLE raw.order_items
    MODIFY TTL ingested_at + INTERVAL 90 DAY;

ALTER TABLE raw.orders_events
    MODIFY TTL occurred_at + INTERVAL 90 DAY;

ALTER TABLE raw.order_event_items
    MODIFY TTL occurred_at + INTERVAL 90 DAY;

ALTER TABLE raw.orders_enriched
    MODIFY TTL occurred_at + INTERVAL 90 DAY;

ALTER TABLE raw.stock_alerts
    MODIFY TTL occurred_at + INTERVAL 90 DAY;

-- Справочники под TTL НЕ попадают: это текущее состояние, а не поток.
-- raw.products, raw.customers, raw.stock живут, пока существует строка
-- в источнике.

ALTER TABLE marts.sales_1m
    MODIFY TTL window_start + INTERVAL 14 DAY;

-- Часовые агрегаты держим дольше: на них строятся дашборды «за месяц».
ALTER TABLE marts.sales_1h
    MODIFY TTL window_start + INTERVAL 180 DAY;
