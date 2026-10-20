{{
  config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = ['customer_id', 'order_id', 'line_no'],
    tags = ['trino', 'silver']
  )
}}

-- Типизированные позиции заказов из bronze.
--
-- Цена и себестоимость берутся из самой позиции, а не из справочника:
-- иначе переоценка товара задним числом изменила бы маржу закрытых сделок.

with parsed as (

    select
        json_value(payload_json, 'lax $.order_id'    returning varchar) as order_id,
        json_value(payload_json, 'lax $.customer_id' returning varchar) as customer_id,
        cast(json_value(payload_json, 'lax $.line_no'     returning varchar) as integer) as line_no,
        json_value(payload_json, 'lax $.sku'         returning varchar) as sku,
        cast(json_value(payload_json, 'lax $.quantity'    returning varchar) as bigint) as quantity,
        cast(json_value(payload_json, 'lax $.price_minor' returning varchar) as bigint) as price_minor,
        cast(json_value(payload_json, 'lax $.cost_minor'  returning varchar) as bigint) as cost_minor,
        coalesce(json_value(payload_json, 'lax $."__deleted"' returning varchar), 'false') as deleted_flag,
        source_offset,
        source_partition,
        ingested_at
    from {{ source('bronze', 'cdc_events') }}
    where source_topic = 'cdc.public.order_items'

    {% if is_incremental() %}
      and ingested_at > (select coalesce(max(ingested_at), from_unixtime(0)) from {{ this }})
    {% endif %}

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by customer_id, order_id, line_no
            order by source_partition desc, source_offset desc
        ) as rn
    from parsed
    where order_id is not null and line_no is not null

)

select
    order_id,
    customer_id,
    line_no,
    sku,
    quantity,
    price_minor,
    cost_minor,
    quantity * price_minor                       as revenue_minor,
    quantity * cost_minor                        as cost_total_minor,
    quantity * (price_minor - cost_minor)        as margin_minor,
    deleted_flag = 'true'                        as is_deleted,
    ingested_at
from deduplicated
where rn = 1
