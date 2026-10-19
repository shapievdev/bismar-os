{{ config(materialized='view') }}

SELECT
    customer_id,
    name,
    inn,
    manager_id,
    region,
    discount_bp,
    is_active,
    updated_at
FROM {{ source('raw', 'customers') }} FINAL
WHERE is_deleted = 0
