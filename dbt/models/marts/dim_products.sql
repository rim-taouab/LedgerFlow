-- Current products (deleted ones filtered out). Grain: one row per product_id.
select
    product_id,
    name,
    category,
    price,
    created_at,
    updated_at
from {{ ref("int_products") }}
where not is_deleted
