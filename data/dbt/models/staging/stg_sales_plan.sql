{{ config(materialized='view') }}

-- manager_id = '' означает план на регион и категорию в целом,
-- без разбивки по менеджеру. Это не пропуск данных, а два уровня плана.

SELECT
    plan_id,
    period_month,
    region,
    category,
    manager_id,
    plan_minor,
    manager_id = '' AS is_region_level
FROM {{ source('raw', 'sales_plan') }} FINAL
WHERE is_deleted = 0
