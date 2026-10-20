{{
  config(
    materialized = 'table',
    partition_by = ['month(feature_date)'],
    tags = ['features']
  )
}}

-- Признаки по артикулу на каждый день с продажами.
--
-- Это offline store для Feast: материализация переносит последнюю
-- строку по каждому sku в Valkey, а обучение берёт из этой же таблицы
-- значения на дату заказа (point-in-time join). Один источник для
-- обучения и инференса — единственный способ не получить train/serve
-- skew: признак, посчитанный в обучении одним SQL, а в сервинге другим
-- кодом, расходится молча.
--
-- Строки есть только за дни с продажами. Дни без продаж не заполняются
-- нулями осознанно: для Feast это «значение не менялось», и TTL
-- feature view закрывает разрыв. Спайн по всем датам раздул бы таблицу
-- в 1000 × 730 строк ради информации «ничего не произошло».

with daily as (

    select
        i.sku,
        cast(o.created_at as date)  as feature_date,
        sum(i.quantity)             as quantity,
        sum(i.revenue_minor)        as revenue_minor,
        count(distinct i.order_id)  as orders_count
    from {{ ref('slv_order_items') }} as i
    inner join {{ ref('slv_orders') }} as o
        on o.order_id = i.order_id and o.customer_id = i.customer_id
    -- Тот же фильтр статусов, что в остальных витринах: иначе модель
    -- обучалась бы на отменённых заказах.
    where o.status in ('CONFIRMED', 'SHIPPED')
      and not o.is_deleted
      and not i.is_deleted
    group by 1, 2

),

windowed as (

    select
        sku,
        feature_date,
        quantity as qty_sold_1d,
        -- RANGE по интервалу, а не ROWS: дни без продаж в таблице
        -- отсутствуют, и ROWS BETWEEN 6 PRECEDING означало бы
        -- «шесть предыдущих дней с продажами», то есть произвольный
        -- период от недели до месяца.
        sum(quantity) over (
            partition by sku
            order by feature_date
            range between interval '6' day preceding and current row
        ) as qty_sold_7d,
        sum(quantity) over (
            partition by sku
            order by feature_date
            range between interval '29' day preceding and current row
        ) as qty_sold_30d,
        sum(revenue_minor) over (
            partition by sku
            order by feature_date
            range between interval '29' day preceding and current row
        ) as revenue_30d_minor,
        sum(orders_count) over (
            partition by sku
            order by feature_date
            range between interval '29' day preceding and current row
        ) as orders_30d,
        count(*) over (
            partition by sku
            order by feature_date
            range between interval '29' day preceding and current row
        ) as days_with_sales_30d
    from daily

)

select
    sku,
    feature_date,
    qty_sold_1d,
    qty_sold_7d,
    qty_sold_30d,
    revenue_30d_minor,
    orders_30d,
    days_with_sales_30d,
    -- Скорость продаж за 30 дней, а не за всю историю: на сезонном
    -- товаре среднее за год бессмысленно — то же требование записано
    -- в системном промпте директора логистики.
    cast(qty_sold_30d as double) / 30.0 as avg_daily_qty_30d,
    cast(qty_sold_7d as double) / 7.0   as avg_daily_qty_7d,
    -- Доля дней с продажами: отличает ровный спрос от разового
    -- крупного заказа с тем же месячным объёмом.
    cast(days_with_sales_30d as double) / 30.0 as sales_day_share_30d,
    -- Временная метка для Feast. Конец дня, а не начало: признак
    -- «продажи за 30 дней на 5 марта» становится известен только
    -- когда день закончился, и point-in-time join не должен
    -- подмешивать его в заказ, сделанный утром того же дня.
    cast(feature_date as timestamp) + interval '1' day as event_timestamp
from windowed
