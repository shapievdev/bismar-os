{{
  config(
    materialized = 'table',
    partition_by = ['month(feature_date)'],
    tags = ['features']
  )
}}

-- Признаки по клиенту на каждый день с заказами.
--
-- Нужны и модели прогноза (клиентский профиль объясняет часть спроса),
-- и агенту: «средний чек» и «частота заказов» — те цифры, которыми
-- коммерческий директор описывает клиента.

with daily as (

    select
        customer_id,
        cast(created_at as date)   as feature_date,
        count(distinct order_id)   as orders_count,
        sum(total_minor)           as revenue_minor
    from {{ ref('slv_orders') }}
    where status in ('CONFIRMED', 'SHIPPED')
      and not is_deleted
    group by 1, 2

),

windowed as (

    select
        customer_id,
        feature_date,
        sum(orders_count) over (
            partition by customer_id
            order by feature_date
            range between interval '6' day preceding and current row
        ) as orders_7d,
        sum(orders_count) over (
            partition by customer_id
            order by feature_date
            range between interval '29' day preceding and current row
        ) as orders_30d,
        sum(revenue_minor) over (
            partition by customer_id
            order by feature_date
            range between interval '6' day preceding and current row
        ) as revenue_7d_minor,
        sum(revenue_minor) over (
            partition by customer_id
            order by feature_date
            range between interval '29' day preceding and current row
        ) as revenue_30d_minor,
        sum(orders_count) over (
            partition by customer_id
            order by feature_date
            range between interval '364' day preceding and current row
        ) as orders_365d,
        -- Предыдущий день с заказом: из него считается фактический
        -- интервал между заказами.
        lag(feature_date) over (
            partition by customer_id
            order by feature_date
        ) as previous_order_date
    from daily

)

select
    customer_id,
    feature_date,
    orders_7d,
    orders_30d,
    orders_365d,
    revenue_7d_minor,
    revenue_30d_minor,
    -- Средний чек за 30 дней. Делитель защищён: клиент мог попасть
    -- в выборку по возврату с нулевым числом заказов.
    case
        when orders_30d > 0 then cast(revenue_30d_minor as double) / orders_30d
        else 0.0
    end as average_order_value_minor,
    -- Частота заказов: дней между заказами в среднем за год.
    -- Считается из числа заказов, а не из интервалов, потому что
    -- интервалы отсутствуют у клиента с единственным заказом.
    case
        when orders_365d > 1 then 365.0 / orders_365d
        else null
    end as order_interval_days_365d,
    case
        when previous_order_date is not null
            then date_diff('day', previous_order_date, feature_date)
        else null
    end as days_since_previous_order,
    cast(feature_date as timestamp) + interval '1' day as event_timestamp
from windowed
