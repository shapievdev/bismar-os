{{
  config(
    materialized = 'table',
    engine = 'ReplacingMergeTree()',
    order_by = '(customer_id)',
    tags = ['clickhouse', 'marts']
  )
}}

-- manager_id и region здесь — основа row-level security в Cube:
-- sales_manager видит только своих клиентов, региональные роли — свой регион.
-- Поэтому колонки не nullable и покрыты тестом not_null.

SELECT
    customer_id,
    name,
    inn,
    manager_id,
    region,
    discount_bp,
    is_active,
    updated_at
FROM {{ ref('stg_customers') }}
