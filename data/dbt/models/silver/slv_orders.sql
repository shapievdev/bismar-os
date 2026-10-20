{{
  config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = ['order_id'],
    partition_by = ['month(created_at)'],
    tags = ['trino', 'silver']
  )
}}

-- Типизированные заказы из bronze.
--
-- Здесь происходит то, ради чего bronze хранит JSON: схема применяется
-- при чтении. Добавление колонки в Postgres не требует ни изменения
-- Flink-джобы, ни миграции Iceberg — только правки этой модели.
--
-- Дедупликация по (order_id) с выбором последней версии по LSN: CDC
-- доставляет каждое изменение строки, и в bronze лежит вся история
-- правок заказа. Витрине нужно текущее состояние.

with parsed as (

    select
        json_value(payload_json, 'lax $.order_id'      returning varchar) as order_id,
        json_value(payload_json, 'lax $.customer_id'   returning varchar) as customer_id,
        json_value(payload_json, 'lax $.manager_id'    returning varchar) as manager_id,
        json_value(payload_json, 'lax $.region'        returning varchar) as region,
        json_value(payload_json, 'lax $.warehouse_id'  returning varchar) as warehouse_id,
        json_value(payload_json, 'lax $.status'        returning varchar) as status,
        cast(json_value(payload_json, 'lax $.total_minor' returning varchar) as bigint) as total_minor,
        -- Debezium с time.precision.mode=connect отдаёт timestamptz
        -- в микросекундах от epoch.
        from_unixtime(
            cast(json_value(payload_json, 'lax $.created_at' returning varchar) as bigint) / 1000000.0
        ) as created_at,
        from_unixtime(
            cast(json_value(payload_json, 'lax $.updated_at' returning varchar) as bigint) / 1000000.0
        ) as updated_at,
        coalesce(json_value(payload_json, 'lax $."__deleted"' returning varchar), 'false') as deleted_flag,
        op,
        source_offset,
        source_partition,
        ingested_at
    from {{ source('bronze', 'cdc_events') }}
    where source_topic = 'cdc.public.orders'

    {% if is_incremental() %}
      -- Инкрементальная сборка по времени доставки, а не по дате заказа:
      -- правка старого заказа приезжает сегодня и должна попасть в сборку.
      and ingested_at > (select coalesce(max(ingested_at), from_unixtime(0)) from {{ this }})
    {% endif %}

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by order_id
            -- Порядок строго по (partition, offset): это единственный
            -- детерминированный порядок, который даёт Kafka. Сортировка
            -- по времени доставки давала бы разный результат при
            -- перечитывании.
            order by source_partition desc, source_offset desc
        ) as rn
    from parsed
    where order_id is not null

)

select
    order_id,
    customer_id,
    manager_id,
    region,
    warehouse_id,
    status,
    total_minor,
    created_at,
    updated_at,
    date(created_at) as order_date,
    deleted_flag = 'true' as is_deleted,
    source_offset as cdc_offset,
    ingested_at
from deduplicated
where rn = 1
