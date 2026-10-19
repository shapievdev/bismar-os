-- Главный инвариант платформы: выручка в витрине равна сумме подтверждённых
-- заказов. Если они разъехались, виновато одно из трёх:
--   * CDC доставил дубль, который не схлопнулся ReplacingMergeTree;
--   * позиция заказа потерялась между orders и order_items;
--   * фильтр по статусам в витрине расходится с источником.
--
-- Допуск 1 копейка на заказ: суммирование по позициям и итог заказа
-- считаются разными путями, и расхождение в пределах округления нормально.

WITH mart AS (
    SELECT sum(revenue_minor) AS revenue_minor
    FROM {{ ref('fct_sales_daily') }}
),

source AS (
    SELECT
        sum(total_minor) AS total_minor,
        count()          AS orders_count
    FROM {{ ref('stg_orders') }}
    WHERE status IN ('CONFIRMED', 'SHIPPED')
)

SELECT
    mart.revenue_minor,
    source.total_minor,
    abs(mart.revenue_minor - source.total_minor) AS diff_minor
FROM mart, source
WHERE abs(mart.revenue_minor - source.total_minor) > source.orders_count
