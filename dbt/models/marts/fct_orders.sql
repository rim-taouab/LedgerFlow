-- Current orders (deleted ones filtered out). Grain: one row per order_id.
select
    order_id,
    customer_id,
    status,
    total_amount,
    currency,
    created_at,
    updated_at
from {{ ref("int_orders") }}
where not is_deleted
