{{
  config(
    materialized = 'table',
    tags = ['trino', 'gold']
  )
}}

-- Год к году.
--
-- Это главная причина, по которой холодный путь существует отдельно
-- от горячего: сравнение с тем же месяцем прошлого года требует истории
-- за два года, а ClickHouse держит 90 дней.
--
-- Сдвиг на год делается через join по вычисленному месяцу, а не через
-- lag(12): lag предполагает, что в данных есть все 12 промежуточных
-- месяцев по каждому разрезу. На реальных данных месяц без продаж
-- в категории — норма, и lag(12) тихо сопоставил бы не те периоды.

with monthly as (

    select
        period_month,
        region,
        category,
        sum(revenue_minor) as revenue_minor,
        sum(margin_minor)  as margin_minor,
        sum(orders_count)  as orders_count
    from {{ ref('gld_sales_monthly') }}
    group by 1, 2, 3

)

select
    cur.period_month,
    cur.region,
    cur.category,
    cur.revenue_minor                                   as revenue_minor,
    prev.revenue_minor                                  as revenue_minor_prev_year,
    cur.margin_minor                                    as margin_minor,
    prev.margin_minor                                   as margin_minor_prev_year,
    cur.orders_count                                    as orders_count,
    prev.orders_count                                   as orders_count_prev_year,
    cur.revenue_minor - coalesce(prev.revenue_minor, 0) as revenue_delta_minor,
    -- Доля роста не определена, когда год назад продаж не было:
    -- возвращаем null, а не ноль и не бесконечность. Ноль читался бы
    -- как «роста нет», что неверно.
    case
        when prev.revenue_minor is null or prev.revenue_minor = 0 then null
        else (cur.revenue_minor - prev.revenue_minor) * 100.0 / prev.revenue_minor
    end                                                 as revenue_growth_percent
from monthly as cur
left join monthly as prev
    on  prev.period_month = cur.period_month - interval '1' year
    and prev.region       = cur.region
    and prev.category     = cur.category
