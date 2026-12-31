-- One row per deduplicated payment change event.
{{ deduped_events("payments") }}

select
    cast({{ json_get('record_key', 'payment_id') }} as bigint) as payment_id,
    operation,
    operation = 'd' as is_deleted,
    try_cast({{ json_get('after_data', 'order_id') }} as bigint) as order_id,
    try_cast({{ json_get('after_data', 'amount') }} as decimal(12, 2)) as amount,
    {{ json_get('after_data', 'payment_status') }} as payment_status,
    try_cast({{ json_get('after_data', 'processed_at') }} as timestamp) as processed_at,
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
