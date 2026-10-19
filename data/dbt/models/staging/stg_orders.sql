{{ config(materialized='view') }}

-- FINAL обязателен: raw.orders — это ReplacingMergeTree, и до слияния
-- кусков в ней лежит несколько версий одной строки. Без FINAL выручка
-- завышается на величину повторных доставок CDC.
--
-- Цена FINAL — чтение с дедупликацией на лету. Для горячего окна в 90 дней
-- это приемлемо; на исторических объёмах тот же расчёт идёт через Iceberg
-- (target trino, модели silver/gold).

SELECT
    order_id,
    customer_id,
    manager_id,
    region,
    warehouse_id,
    status,
    total_minor,
    workflow_id,
    created_at,
    updated_at,
    toDate(created_at) AS order_date
FROM {{ source('raw', 'orders') }} FINAL
WHERE is_deleted = 0
