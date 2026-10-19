{{
  config(
    materialized = 'table',
    engine = 'ReplacingMergeTree()',
    order_by = '(warehouse_id, sku)',
    tags = ['clickhouse', 'marts']
  )
}}

-- Текущие остатки с оборачиваемостью.
--
-- Скорость продаж берётся за 30 дней, а не за всю историю: на сезонном
-- товаре среднее за два года даёт бессмысленный прогноз исчерпания.

WITH velocity AS (
    SELECT
        i.sku,
        sum(i.quantity) / 30.0 AS qty_per_day
    FROM {{ ref('stg_order_items') }} AS i
    INNER JOIN {{ ref('stg_orders') }} AS o
        ON o.order_id = i.order_id AND o.customer_id = i.customer_id
    WHERE o.status IN ('CONFIRMED', 'SHIPPED')
      AND o.order_date >= today() - 30
    GROUP BY i.sku
)

SELECT
    s.warehouse_id,
    s.sku,
    p.name                                       AS product_name,
    p.category,
    s.quantity,
    s.reserved,
    s.available,
    s.quantity * p.cost_minor                    AS stock_value_minor,
    coalesce(v.qty_per_day, 0.0)                 AS sales_velocity_per_day,
    -- 999999 вместо NULL: метрика «дней до исчерпания» уходит в Cube,
    -- и NULL в агрегате там превратился бы в неинтерпретируемый результат.
    -- Большое число читается однозначно — «не исчерпается в обозримом сроке».
    if(coalesce(v.qty_per_day, 0.0) > 0,
       s.available / v.qty_per_day,
       999999.0)                                 AS days_to_runout,
    s.updated_at
FROM {{ ref('stg_stock') }} AS s
INNER JOIN {{ ref('stg_products') }} AS p
    ON p.sku = s.sku
LEFT JOIN velocity AS v
    ON v.sku = s.sku
