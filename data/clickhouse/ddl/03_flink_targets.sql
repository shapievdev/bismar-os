-- Целевые таблицы Flink-джоб (этап 2, профиль stream).
--
-- Создаются всегда, даже без профиля stream: тогда они просто пустые.
-- dbt-модели и Cube на них ссылаются, и отсутствие таблицы ломало бы сборку
-- витрин на профиле core.
--
-- ИДЕМПОТЕНТНОСТЬ ЗАПИСИ
-- Flink гарантирует exactly-once через чекпоинты и транзакционный Kafka sink,
-- но запись в ClickHouse идёт через собственный sink (официального
-- JDBC-коннектора под Flink 2.x нет — см. ADR-0013). Поэтому вторая линия
-- защиты на стороне ClickHouse:
--   * ReplacingMergeTree с версией — повторная вставка того же ключа
--     вытесняется при мерже;
--   * ключ сортировки включает event_id или границу окна, то есть ровно то,
--     что Flink пересоздаёт детерминированно при восстановлении из чекпоинта;
--   * insert_deduplicate=1 (users.d/bismar.xml) отбрасывает повторный
--     идентичный блок ещё до записи.
-- smoke-stream проверяет это, перезапуская TaskManager под нагрузкой
-- и сверяя счётчики.

-- ------------------------------------------------- оконные агрегаты продаж
CREATE TABLE IF NOT EXISTS marts.sales_1m
(
    window_start DateTime('UTC'),
    window_end   DateTime('UTC'),
    category     LowCardinality(String),
    region       LowCardinality(String),
    orders_count UInt64,
    revenue_minor Int64,
    margin_minor Int64,
    -- Версия — момент закрытия окна у Flink. Пересчёт того же окна
    -- после восстановления даёт ту же версию и вытесняет старую строку.
    version      UInt64,
    inserted_at  DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (window_start, category, region);

CREATE TABLE IF NOT EXISTS marts.sales_1h
(
    window_start DateTime('UTC'),
    window_end   DateTime('UTC'),
    category     LowCardinality(String),
    region       LowCardinality(String),
    orders_count UInt64,
    revenue_minor Int64,
    margin_minor Int64,
    version      UInt64,
    inserted_at  DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(window_start)
ORDER BY (window_start, category, region);

-- ------------------------------------------------- алерты по остаткам
CREATE TABLE IF NOT EXISTS raw.stock_alerts
(
    event_id      String,
    occurred_at   DateTime64(3, 'UTC'),
    kind          LowCardinality(String),
    severity      LowCardinality(String),
    sku           String,
    warehouse_id  LowCardinality(String),
    quantity      Int64,
    delta         Int64,
    days_to_runout Float64,
    sales_velocity_per_day Float64,
    message       String,
    trace_id      String,
    version       UInt64,
    inserted_at   DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMMDD(occurred_at)
-- event_id первым: алерт уникален по событию, и повторная доставка
-- того же алерта из чекпоинта схлопывается.
ORDER BY (event_id);

-- Проекция под запрос дашборда «последние алерты по складу»: без неё
-- сортировка по event_id заставляла бы читать всю партицию.
ALTER TABLE raw.stock_alerts
    ADD PROJECTION IF NOT EXISTS by_warehouse_time
    (
        SELECT *
        ORDER BY (warehouse_id, occurred_at, sku)
    );

-- ------------------------------------------------- обогащённые заказы
CREATE TABLE IF NOT EXISTS raw.orders_enriched
(
    event_id      String,
    occurred_at   DateTime64(3, 'UTC'),
    order_id      String,
    customer_id   String,
    customer_name String,
    manager_id    LowCardinality(String),
    region        LowCardinality(String),
    total_minor   Int64,
    categories    Array(LowCardinality(String)),
    trace_id      String,
    version       UInt64,
    inserted_at   DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(occurred_at)
ORDER BY (event_id);

-- ------------------------------------------------- бизнес-события
-- Заполняется Flink-джобой из топика bismar.orders.events (Protobuf).
-- Kafka engine этот топик не читает — почему, объяснено в 02_kafka_engine.sql.
CREATE TABLE IF NOT EXISTS raw.orders_events
(
    event_id     String,
    event_type   LowCardinality(String),
    occurred_at  DateTime64(3, 'UTC'),
    producer     LowCardinality(String),
    trace_id     String,
    order_id     String,
    customer_id  String,
    manager_id   LowCardinality(String),
    region       LowCardinality(String),
    warehouse_id LowCardinality(String),
    total_minor  Int64,
    version      UInt64,
    inserted_at  DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(occurred_at)
ORDER BY (event_id);

CREATE TABLE IF NOT EXISTS raw.order_event_items
(
    event_id     String,
    order_id     String,
    sku          String,
    category     LowCardinality(String),
    quantity     Int64,
    price_minor  Int64,
    cost_minor   Int64,
    occurred_at  DateTime64(3, 'UTC'),
    version      UInt64
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(occurred_at)
ORDER BY (event_id, sku);
