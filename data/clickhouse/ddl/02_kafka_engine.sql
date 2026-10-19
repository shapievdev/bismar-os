-- Стартовый режим приёма: Kafka engine + materialized views, без Flink.
-- Включается при CLICKHOUSE_INGEST_MODE=kafka_engine (по умолчанию).
--
-- ПОЧЕМУ ЗДЕСЬ CDC-ТОПИКИ, А НЕ bismar.orders.events
--
-- Бизнес-события лежат в Kafka в формате Confluent Protobuf: перед телом
-- сообщения идут magic-байт, id схемы и индексы сообщения. ClickHouse умеет
-- разбирать Avro в формате Confluent (AvroConfluent + реестр схем), но для
-- Protobuf поддержки реестра у него нет: формат ProtobufSingle ожидает «чистое»
-- сообщение без 5-байтового заголовка и берёт схему из файла.
--
-- Поэтому:
--   * стартовый путь (этап 1) читает топики cdc.* — это Avro со схемами
--     в Schema Registry, который ClickHouse разбирает нативно. Заказ появляется
--     в raw.orders через 1-2 секунды после коммита в Citus;
--   * бизнес-события (Protobuf) читает Flink (этап 2, профиль stream) —
--     там есть KafkaProtobufDeserializer, и там же считаются окна и аномалии,
--     которых Kafka engine всё равно не умеет.
--
-- Это не обход ограничения, а разделение по возможностям: Kafka engine хорош
-- как «вставить как есть», Flink — как «посчитать состояние».

-- ---------------------------------------------------------------- orders
CREATE TABLE IF NOT EXISTS raw.orders_cdc_queue
(
    order_id        String,
    customer_id     String,
    manager_id      String,
    region          String,
    warehouse_id    String,
    status          String,
    total_minor     Int64,
    workflow_id     Nullable(String),
    idempotency_key Nullable(String),
    created_at      Int64,
    updated_at      Int64,
    -- Поля, добавленные ExtractNewRecordState (префикс __ по умолчанию).
    __op            LowCardinality(String),
    __ts_ms         Int64,
    __source_lsn    Nullable(Int64),
    __source_table  LowCardinality(String),
    __deleted       LowCardinality(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = '{kafka_bootstrap}',
    kafka_topic_list = 'cdc.public.orders',
    kafka_group_name = 'clickhouse-orders-cdc',
    kafka_format = 'AvroConfluent',
    format_avro_schema_registry_url = '{schema_registry_url}',
    -- Одно битое сообщение не должно останавливать поток: такие попадают
    -- в виртуальный столбец _error и видны в system.kafka_consumers.
    kafka_handle_error_mode = 'stream',
    input_format_avro_allow_missing_fields = 1,
    kafka_num_consumers = 1,
    kafka_max_block_size = 4096,
    kafka_poll_max_batch_size = 1000,
    kafka_flush_interval_ms = 1000;

-- ReplacingMergeTree + версия по LSN: повторная доставка того же изменения
-- (ребаланс, перезапуск коннектора) не создаёт второй строки.
-- LSN монотонен в рамках одного слота репликации, поэтому он же задаёт порядок.
CREATE TABLE IF NOT EXISTS raw.orders
(
    order_id        String,
    customer_id     String,
    manager_id      LowCardinality(String),
    region          LowCardinality(String),
    warehouse_id    LowCardinality(String),
    status          LowCardinality(String),
    total_minor     Int64,
    workflow_id     String,
    created_at      DateTime64(3, 'UTC'),
    updated_at      DateTime64(3, 'UTC'),
    op              LowCardinality(String),
    is_deleted      UInt8,
    cdc_version     Int64,
    ingested_at     DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(cdc_version, is_deleted)
PARTITION BY toYYYYMM(created_at)
ORDER BY (customer_id, order_id)
SETTINGS index_granularity = 8192;

CREATE MATERIALIZED VIEW IF NOT EXISTS raw.orders_mv TO raw.orders AS
SELECT
    order_id,
    customer_id,
    manager_id,
    region,
    warehouse_id,
    status,
    total_minor,
    coalesce(workflow_id, '')                      AS workflow_id,
    -- Debezium с time.precision.mode=connect отдаёт timestamptz
    -- в микросекундах от epoch.
    fromUnixTimestamp64Micro(created_at, 'UTC')    AS created_at,
    fromUnixTimestamp64Micro(updated_at, 'UTC')    AS updated_at,
    __op                                           AS op,
    if(__deleted = 'true', 1, 0)                   AS is_deleted,
    coalesce(__source_lsn, __ts_ms)                AS cdc_version,
    now()                                          AS ingested_at
FROM raw.orders_cdc_queue
WHERE length(_error) = 0;

-- ---------------------------------------------------------------- order_items
CREATE TABLE IF NOT EXISTS raw.order_items_cdc_queue
(
    order_id       String,
    customer_id    String,
    line_no        Int32,
    sku            String,
    quantity       Int64,
    price_minor    Int64,
    cost_minor     Int64,
    __op           LowCardinality(String),
    __ts_ms        Int64,
    __source_lsn   Nullable(Int64),
    __source_table LowCardinality(String),
    __deleted      LowCardinality(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = '{kafka_bootstrap}',
    kafka_topic_list = 'cdc.public.order_items',
    kafka_group_name = 'clickhouse-order-items-cdc',
    kafka_format = 'AvroConfluent',
    format_avro_schema_registry_url = '{schema_registry_url}',
    kafka_handle_error_mode = 'stream',
    input_format_avro_allow_missing_fields = 1,
    kafka_max_block_size = 4096,
    kafka_flush_interval_ms = 1000;

CREATE TABLE IF NOT EXISTS raw.order_items
(
    order_id     String,
    customer_id  String,
    line_no      Int32,
    sku          String,
    quantity     Int64,
    price_minor  Int64,
    cost_minor   Int64,
    op           LowCardinality(String),
    is_deleted   UInt8,
    cdc_version  Int64,
    ingested_at  DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(cdc_version, is_deleted)
ORDER BY (customer_id, order_id, line_no);

CREATE MATERIALIZED VIEW IF NOT EXISTS raw.order_items_mv TO raw.order_items AS
SELECT
    order_id,
    customer_id,
    line_no,
    sku,
    quantity,
    price_minor,
    cost_minor,
    __op                            AS op,
    if(__deleted = 'true', 1, 0)    AS is_deleted,
    coalesce(__source_lsn, __ts_ms) AS cdc_version,
    now()                           AS ingested_at
FROM raw.order_items_cdc_queue
WHERE length(_error) = 0;

-- ---------------------------------------------------------------- products
CREATE TABLE IF NOT EXISTS raw.products_cdc_queue
(
    sku            String,
    name           String,
    category       String,
    price_minor    Int64,
    cost_minor     Int64,
    unit           String,
    is_active      UInt8,
    created_at     Int64,
    updated_at     Int64,
    __op           LowCardinality(String),
    __ts_ms        Int64,
    __source_lsn   Nullable(Int64),
    __source_table LowCardinality(String),
    __deleted      LowCardinality(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = '{kafka_bootstrap}',
    kafka_topic_list = 'cdc.public.products',
    kafka_group_name = 'clickhouse-products-cdc',
    kafka_format = 'AvroConfluent',
    format_avro_schema_registry_url = '{schema_registry_url}',
    kafka_handle_error_mode = 'stream',
    input_format_avro_allow_missing_fields = 1,
    kafka_flush_interval_ms = 1000;

CREATE TABLE IF NOT EXISTS raw.products
(
    sku         String,
    name        String,
    category    LowCardinality(String),
    price_minor Int64,
    cost_minor  Int64,
    unit        LowCardinality(String),
    is_active   UInt8,
    updated_at  DateTime64(3, 'UTC'),
    is_deleted  UInt8,
    cdc_version Int64
)
ENGINE = ReplacingMergeTree(cdc_version, is_deleted)
ORDER BY sku;

CREATE MATERIALIZED VIEW IF NOT EXISTS raw.products_mv TO raw.products AS
SELECT
    sku,
    name,
    category,
    price_minor,
    cost_minor,
    unit,
    is_active,
    fromUnixTimestamp64Micro(updated_at, 'UTC') AS updated_at,
    if(__deleted = 'true', 1, 0)                AS is_deleted,
    coalesce(__source_lsn, __ts_ms)             AS cdc_version
FROM raw.products_cdc_queue
WHERE length(_error) = 0;

-- ---------------------------------------------------------------- customers
CREATE TABLE IF NOT EXISTS raw.customers_cdc_queue
(
    customer_id    String,
    name           String,
    inn            Nullable(String),
    manager_id     String,
    region         String,
    discount_bp    Int32,
    is_active      UInt8,
    created_at     Int64,
    updated_at     Int64,
    __op           LowCardinality(String),
    __ts_ms        Int64,
    __source_lsn   Nullable(Int64),
    __source_table LowCardinality(String),
    __deleted      LowCardinality(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = '{kafka_bootstrap}',
    kafka_topic_list = 'cdc.public.customers',
    kafka_group_name = 'clickhouse-customers-cdc',
    kafka_format = 'AvroConfluent',
    format_avro_schema_registry_url = '{schema_registry_url}',
    kafka_handle_error_mode = 'stream',
    input_format_avro_allow_missing_fields = 1,
    kafka_flush_interval_ms = 1000;

CREATE TABLE IF NOT EXISTS raw.customers
(
    customer_id String,
    name        String,
    inn         String,
    manager_id  LowCardinality(String),
    region      LowCardinality(String),
    discount_bp Int32,
    is_active   UInt8,
    updated_at  DateTime64(3, 'UTC'),
    is_deleted  UInt8,
    cdc_version Int64
)
ENGINE = ReplacingMergeTree(cdc_version, is_deleted)
ORDER BY customer_id;

CREATE MATERIALIZED VIEW IF NOT EXISTS raw.customers_mv TO raw.customers AS
SELECT
    customer_id,
    name,
    coalesce(inn, '')                           AS inn,
    manager_id,
    region,
    discount_bp,
    is_active,
    fromUnixTimestamp64Micro(updated_at, 'UTC') AS updated_at,
    if(__deleted = 'true', 1, 0)                AS is_deleted,
    coalesce(__source_lsn, __ts_ms)             AS cdc_version
FROM raw.customers_cdc_queue
WHERE length(_error) = 0;

-- ---------------------------------------------------------------- stock
CREATE TABLE IF NOT EXISTS raw.stock_cdc_queue
(
    warehouse_id   String,
    sku            String,
    quantity       Int64,
    reserved       Int64,
    updated_at     Int64,
    __op           LowCardinality(String),
    __ts_ms        Int64,
    __source_lsn   Nullable(Int64),
    __source_table LowCardinality(String),
    __deleted      LowCardinality(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = '{kafka_bootstrap}',
    kafka_topic_list = 'cdc.public.stock',
    kafka_group_name = 'clickhouse-stock-cdc',
    kafka_format = 'AvroConfluent',
    format_avro_schema_registry_url = '{schema_registry_url}',
    kafka_handle_error_mode = 'stream',
    input_format_avro_allow_missing_fields = 1,
    kafka_flush_interval_ms = 1000;

CREATE TABLE IF NOT EXISTS raw.stock
(
    warehouse_id LowCardinality(String),
    sku          String,
    quantity     Int64,
    reserved     Int64,
    available    Int64,
    updated_at   DateTime64(3, 'UTC'),
    is_deleted   UInt8,
    cdc_version  Int64
)
ENGINE = ReplacingMergeTree(cdc_version, is_deleted)
ORDER BY (warehouse_id, sku);

CREATE MATERIALIZED VIEW IF NOT EXISTS raw.stock_mv TO raw.stock AS
SELECT
    warehouse_id,
    sku,
    quantity,
    reserved,
    quantity - reserved                         AS available,
    fromUnixTimestamp64Micro(updated_at, 'UTC') AS updated_at,
    if(__deleted = 'true', 1, 0)                AS is_deleted,
    coalesce(__source_lsn, __ts_ms)             AS cdc_version
FROM raw.stock_cdc_queue
WHERE length(_error) = 0;

-- ---------------------------------------------------------------- ошибки приёма
-- Сообщения, которые не удалось разобрать. Без этой таблицы битое сообщение
-- просто исчезает, и расхождение в витрине потом не на что списать.
CREATE TABLE IF NOT EXISTS raw.cdc_errors
(
    topic      LowCardinality(String),
    error      String,
    raw_message String,
    occurred_at DateTime DEFAULT now()
)
ENGINE = MergeTree
ORDER BY (topic, occurred_at)
TTL occurred_at + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS raw.orders_cdc_errors_mv TO raw.cdc_errors AS
SELECT 'cdc.public.orders' AS topic, _error AS error, _raw_message AS raw_message, now() AS occurred_at
FROM raw.orders_cdc_queue
WHERE length(_error) > 0;

CREATE MATERIALIZED VIEW IF NOT EXISTS raw.order_items_cdc_errors_mv TO raw.cdc_errors AS
SELECT 'cdc.public.order_items' AS topic, _error AS error, _raw_message AS raw_message, now() AS occurred_at
FROM raw.order_items_cdc_queue
WHERE length(_error) > 0;

CREATE MATERIALIZED VIEW IF NOT EXISTS raw.stock_cdc_errors_mv TO raw.cdc_errors AS
SELECT 'cdc.public.stock' AS topic, _error AS error, _raw_message AS raw_message, now() AS occurred_at
FROM raw.stock_cdc_queue
WHERE length(_error) > 0;

-- ---------------------------------------------------------------- sales_plan
CREATE TABLE IF NOT EXISTS raw.sales_plan_cdc_queue
(
    plan_id        Int64,
    period_month   Int32,
    region         String,
    category       String,
    manager_id     Nullable(String),
    plan_minor     Int64,
    created_at     Int64,
    __op           LowCardinality(String),
    __ts_ms        Int64,
    __source_lsn   Nullable(Int64),
    __source_table LowCardinality(String),
    __deleted      LowCardinality(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = '{kafka_bootstrap}',
    kafka_topic_list = 'cdc.public.sales_plan',
    kafka_group_name = 'clickhouse-sales-plan-cdc',
    kafka_format = 'AvroConfluent',
    format_avro_schema_registry_url = '{schema_registry_url}',
    kafka_handle_error_mode = 'stream',
    input_format_avro_allow_missing_fields = 1,
    kafka_flush_interval_ms = 1000;

CREATE TABLE IF NOT EXISTS raw.sales_plan
(
    plan_id      Int64,
    period_month Date,
    region       LowCardinality(String),
    category     LowCardinality(String),
    manager_id   LowCardinality(String),
    plan_minor   Int64,
    is_deleted   UInt8,
    cdc_version  Int64
)
ENGINE = ReplacingMergeTree(cdc_version, is_deleted)
ORDER BY plan_id;

CREATE MATERIALIZED VIEW IF NOT EXISTS raw.sales_plan_mv TO raw.sales_plan AS
SELECT
    plan_id,
    -- Debezium с time.precision.mode=connect отдаёт date как число дней
    -- от epoch.
    toDate(period_month)            AS period_month,
    region,
    category,
    coalesce(manager_id, '')        AS manager_id,
    plan_minor,
    if(__deleted = 'true', 1, 0)    AS is_deleted,
    coalesce(__source_lsn, __ts_ms) AS cdc_version
FROM raw.sales_plan_cdc_queue
WHERE length(_error) = 0;
