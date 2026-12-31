-- One row per deduplicated customer change event. Keys come from the record key
-- (so deletes, which have no `after`, still identify the row). Email is kept here
-- but dropped from the marts.
{{ deduped_events("customers") }}

select
    cast({{ json_get('record_key', 'customer_id') }} as bigint) as customer_id,
    operation,
    operation = 'd' as is_deleted,
    {{ json_get('after_data', 'email') }} as email,
    {{ json_get('after_data', 'country') }} as country,
    {{ json_get('after_data', 'status') }} as status,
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
