{{ config(materialized='view') }}

SELECT
    sku,
    name,
    category,
    price_minor,
    cost_minor,
    unit,
    is_active,
    updated_at
FROM {{ source('raw', 'products') }} FINAL
WHERE is_deleted = 0
