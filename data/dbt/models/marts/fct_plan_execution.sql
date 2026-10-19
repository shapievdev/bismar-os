{{
  config(
    materialized = 'table',
    engine = 'MergeTree()',
    order_by = '(period_month, region, category, manager_id)',
    tags = ['clickhouse', 'marts']
  )
}}

-- Выполнение плана продаж.
--
-- Соединение по менеджеру и по региону — два разных уровня плана, поэтому
-- факт агрегируется дважды и складывается, а не джойнится один раз:
-- план на регион в целом нельзя сравнивать с продажами одного менеджера.

WITH fact_by_manager AS (
    SELECT
        toStartOfMonth(order_date) AS period_month,
        region,
        category,
        manager_id,
        sum(revenue_minor)         AS revenue_minor
    FROM {{ ref('fct_sales_daily') }}
    GROUP BY period_month, region, category, manager_id
),

fact_by_region AS (
    SELECT
        toStartOfMonth(order_date) AS period_month,
        region,
        category,
        ''                         AS manager_id,
        sum(revenue_minor)         AS revenue_minor
    FROM {{ ref('fct_sales_daily') }}
    GROUP BY period_month, region, category
),

fact AS (
    SELECT * FROM fact_by_manager
    UNION ALL
    SELECT * FROM fact_by_region
)

SELECT
    p.period_month,
    p.region,
    p.category,
    p.manager_id,
    p.is_region_level,
    p.plan_minor,
    coalesce(f.revenue_minor, 0)                     AS revenue_minor,
    coalesce(f.revenue_minor, 0) - p.plan_minor      AS deviation_minor,
    if(p.plan_minor > 0,
       coalesce(f.revenue_minor, 0) / p.plan_minor,
       0.0)                                          AS execution_ratio
FROM {{ ref('stg_sales_plan') }} AS p
LEFT JOIN fact AS f
    ON  f.period_month = p.period_month
    AND f.region       = p.region
    AND f.category     = p.category
    AND f.manager_id   = p.manager_id
