{{
  config(
    materialized = 'table',
    partition_by = ['month(period_month)'],
    tags = ['trino', 'gold']
  )
}}

-- Продажи по месяцам за всю историю.
--
-- Это НЕ дубль marts.fct_sales_daily из ClickHouse. Там горячее окно
-- в 90 дней и дневная гранулярность для табло; здесь — вся история
-- из Iceberg, на которой считаются год к году и сезонность.
-- Разделение осознанное: ClickHouse пересобирается из Iceberg
-- (Spark-джоба backfill), обратное неверно.

with lines as (

    select
        date_trunc('month', o.created_at)  as period_month,
        o.region,
        o.manager_id,
        p.category,
        o.order_id,
        o.customer_id,
        i.quantity,
        i.revenue_minor,
        i.cost_total_minor,
        i.margin_minor
    from {{ ref('slv_order_items') }} as i
    inner join {{ ref('slv_orders') }} as o
        on o.order_id = i.order_id and o.customer_id = i.customer_id
    inner join {{ ref('slv_products') }} as p
        on p.sku = i.sku
    -- Только подтверждённые и отгруженные: тот же фильтр, что в витрине
    -- ClickHouse. Расхождение фильтров сделало бы сравнение «год к году»
    -- сравнением разных величин.
    where o.status in ('CONFIRMED', 'SHIPPED')
      and not o.is_deleted
      and not i.is_deleted

)

select
    period_month,
    region,
    category,
    manager_id,
    count(distinct order_id)    as orders_count,
    count(distinct customer_id) as customers_count,
    sum(quantity)               as items_count,
    sum(revenue_minor)          as revenue_minor,
    sum(cost_total_minor)       as cost_minor,
    sum(margin_minor)           as margin_minor
from lines
group by 1, 2, 3, 4
