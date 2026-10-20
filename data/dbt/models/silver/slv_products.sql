{{
  config(
    materialized = 'table',
    tags = ['trino', 'silver']
  )
}}

-- Справочник товаров. Полная перестройка, а не инкремент: товаров
-- тысячи, и собрать таблицу заново дешевле, чем мержить изменения.

with parsed as (

    select
        json_value(payload_json, 'lax $.sku'      returning varchar) as sku,
        json_value(payload_json, 'lax $.name'     returning varchar) as name,
        json_value(payload_json, 'lax $.category' returning varchar) as category,
        cast(json_value(payload_json, 'lax $.price_minor' returning varchar) as bigint) as price_minor,
        cast(json_value(payload_json, 'lax $.cost_minor'  returning varchar) as bigint) as cost_minor,
        json_value(payload_json, 'lax $.unit'     returning varchar) as unit,
        coalesce(json_value(payload_json, 'lax $."__deleted"' returning varchar), 'false') as deleted_flag,
        source_offset,
        source_partition
    from {{ source('bronze', 'cdc_events') }}
    where source_topic = 'cdc.public.products'

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by sku
            order by source_partition desc, source_offset desc
        ) as rn
    from parsed
    where sku is not null

)

select
    sku,
    name,
    category,
    price_minor,
    cost_minor,
    unit
from deduplicated
where rn = 1 and deleted_flag <> 'true'
