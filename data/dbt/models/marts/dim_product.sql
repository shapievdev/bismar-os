{{
  config(
    materialized = 'table',
    engine = 'ReplacingMergeTree()',
    order_by = '(sku)',
    tags = ['clickhouse', 'marts']
  )
}}

SELECT
    sku,
    name,
    category,
    price_minor,
    cost_minor,
    unit,
    is_active,
    updated_at
FROM {{ ref('stg_products') }}
