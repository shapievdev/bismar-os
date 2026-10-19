{{
  config(
    materialized = 'table',
    engine = 'MergeTree()',
    order_by = '(order_date, region, category, manager_id)',
    partition_by = 'toYYYYMM(order_date)',
    tags = ['clickhouse', 'marts']
  )
}}

-- Продажи по дням, категориям и регионам — основная витрина для Cube.
--
-- Считаются только подтверждённые и отгруженные заказы: включать NEW
-- и AWAITING_APPROVAL в выручку означало бы показывать директору деньги,
-- которые ещё могут не прийти.

WITH lines AS (
    SELECT
        o.order_date,
        o.region,
        o.manager_id,
        o.customer_id,
        o.order_id,
        p.category,
        i.quantity,
        i.revenue_minor,
        i.cost_total_minor,
        i.margin_minor
    FROM {{ ref('stg_order_items') }} AS i
    INNER JOIN {{ ref('stg_orders') }} AS o
        ON o.order_id = i.order_id AND o.customer_id = i.customer_id
    INNER JOIN {{ ref('stg_products') }} AS p
        ON p.sku = i.sku
    WHERE o.status IN ('CONFIRMED', 'SHIPPED')
)

SELECT
    order_date,
    region,
    category,
    manager_id,
    uniqExact(order_id)            AS orders_count,
    uniqExact(customer_id)         AS customers_count,
    sum(quantity)                  AS items_count,
    sum(revenue_minor)             AS revenue_minor,
    sum(cost_total_minor)          AS cost_minor,
    sum(margin_minor)              AS margin_minor
FROM lines
GROUP BY order_date, region, category, manager_id
