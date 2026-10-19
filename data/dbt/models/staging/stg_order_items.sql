{{ config(materialized='view') }}

-- Себестоимость и цена фиксируются в момент заказа и лежат в самой позиции,
-- а не берутся из справочника: иначе переоценка товара задним числом
-- изменила бы маржу закрытых сделок.

SELECT
    oi.order_id,
    oi.customer_id,
    oi.line_no,
    oi.sku,
    oi.quantity,
    oi.price_minor,
    oi.cost_minor,
    oi.quantity * oi.price_minor                        AS revenue_minor,
    oi.quantity * oi.cost_minor                         AS cost_total_minor,
    oi.quantity * (oi.price_minor - oi.cost_minor)      AS margin_minor
FROM {{ source('raw', 'order_items') }} FINAL AS oi
WHERE oi.is_deleted = 0
