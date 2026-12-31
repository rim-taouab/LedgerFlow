-- One row per deduplicated order_item change event.
{{ deduped_events("order_items") }}

select
    cast({{ json_get('record_key', 'order_item_id') }} as bigint) as order_item_id,
    operation,
    operation = 'd' as is_deleted,
    try_cast({{ json_get('after_data', 'order_id') }} as bigint) as order_id,
    try_cast({{ json_get('after_data', 'product_id') }} as bigint) as product_id,
    try_cast({{ json_get('after_data', 'quantity') }} as integer) as quantity,
    try_cast({{ json_get('after_data', 'unit_price') }} as decimal(12, 2)) as unit_price,
    try_cast({{ json_get('after_data', 'created_at') }} as timestamp) as created_at,
    try_cast({{ json_get('after_data', 'updated_at') }} as timestamp) as updated_at,
    source_lsn,
    source_ts,
    source_tx_id,
    kafka_topic,
    kafka_partition,
    kafka_offset,
    cast(ingested_at as timestamp) as ingested_at
from logical_deduped
