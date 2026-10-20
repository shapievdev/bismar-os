{{
  config(
    materialized = 'table',
    tags = ['trino', 'gold']
  )
}}

-- Сезонность по категориям: индекс месяца к среднему по году.
--
-- Нужна двум потребителям: прогнозу спроса (ml/demand_forecast берёт
-- её как признак) и закупкам. Считается по Iceberg, потому что
-- осмысленный сезонный индекс требует минимум двух полных лет.
--
-- Индекс считается от СРЕДНЕГО МЕСЯЧНОГО, а не от суммы за год:
-- при неполном последнем годе сумма занижена, и все индексы поехали бы.

with monthly as (

    select
        category,
        period_month,
        month(period_month)   as month_number,
        sum(revenue_minor)    as revenue_minor
    from {{ ref('gld_sales_monthly') }}
    group by 1, 2, 3

),

category_baseline as (

    select
        category,
        avg(revenue_minor) as avg_month_revenue_minor,
        count(*)           as months_observed
    from monthly
    group by 1

),

by_month as (

    select
        m.category,
        m.month_number,
        avg(m.revenue_minor) as avg_revenue_minor,
        count(*)             as years_observed
    from monthly as m
    group by 1, 2

)

select
    b.category,
    b.month_number,
    b.avg_revenue_minor,
    c.avg_month_revenue_minor,
    case
        when c.avg_month_revenue_minor = 0 then null
        else b.avg_revenue_minor / c.avg_month_revenue_minor
    end          as seasonality_index,
    b.years_observed,
    -- Индекс по одному наблюдению — это не сезонность, а одно значение.
    -- Флаг нужен потребителям, чтобы отличать оценку от шума.
    b.years_observed >= 2 as is_reliable
from by_month as b
inner join category_baseline as c
    on c.category = b.category
