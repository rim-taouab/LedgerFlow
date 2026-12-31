-- Current payments (deleted ones filtered out). Grain: one row per payment_id.
select
    payment_id,
    order_id,
    amount,
    payment_status,
    processed_at,
    created_at,
    updated_at
from {{ ref("int_payments") }}
where not is_deleted
