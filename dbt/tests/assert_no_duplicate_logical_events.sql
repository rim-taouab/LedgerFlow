-- After deduplication, no (table, entity key, source_lsn, operation) identity
-- may appear more than once. Any rows here fail the test.
{% set models = {
    "customers": "customer_id", "products": "product_id", "orders": "order_id",
    "order_items": "order_item_id", "payments": "payment_id"
} %}

with events as (
    {% for table, key in models.items() %}
    select '{{ table }}' as source_table, {{ key }} as entity_key, source_lsn, operation
    from {{ ref("stg_" ~ table) }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
)

select source_table, entity_key, source_lsn, operation, count(*) as n
from events
group by 1, 2, 3, 4
having count(*) > 1
