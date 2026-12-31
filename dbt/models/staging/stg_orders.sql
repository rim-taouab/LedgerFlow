-- One row per deduplicated order change event.
{{ deduped_events("orders") }}

select
    cast({{ json_get('record_key', 'order_id') }} as bigint) as order_id,
    operation,
    operation = 'd' as is_deleted,
    try_cast({{ json_get('after_data', 'customer_id') }} as bigint) as customer_id,
    {{ json_get('after_data', 'status') }} as status,
    try_cast({{ json_get('after_data', 'total_amount') }} as decimal(12, 2)) as total_amount,
    {{ json_get('after_data', 'currency') }} as currency,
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
