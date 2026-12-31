-- One row per deduplicated product change event.
{{ deduped_events("products") }}

select
    cast({{ json_get('record_key', 'product_id') }} as bigint) as product_id,
    operation,
    operation = 'd' as is_deleted,
    {{ json_get('after_data', 'name') }} as name,
    {{ json_get('after_data', 'category') }} as category,
    try_cast({{ json_get('after_data', 'price') }} as decimal(12, 2)) as price,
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
