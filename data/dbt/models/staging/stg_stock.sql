{{ config(materialized='view') }}

SELECT
    warehouse_id,
    sku,
    quantity,
    reserved,
    available,
    updated_at
FROM {{ source('raw', 'stock') }} FINAL
WHERE is_deleted = 0
