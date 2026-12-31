-- Current customers (deleted ones filtered out). Email is intentionally omitted.
-- Grain: one row per customer_id.
select
    customer_id,
    country,
    status,
    created_at,
    updated_at
from {{ ref("int_customers") }}
where not is_deleted
