-- Current order items (deleted ones filtered out). Grain: one row per
-- order_item_id. line_total = quantity * unit_price.
select
    order_item_id,
    order_id,
    product_id,
    quantity,
    unit_price,
    (quantity * unit_price) as line_total,
    created_at,
    updated_at
from {{ ref("int_order_items") }}
where not is_deleted
