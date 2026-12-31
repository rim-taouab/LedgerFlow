-- No physical message identity (topic, partition, offset) survives twice.
{% set tables = ["customers", "products", "orders", "order_items", "payments"] %}

with events as (
    {% for table in tables %}
    select kafka_topic, kafka_partition, kafka_offset from {{ ref("stg_" ~ table) }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
)

select kafka_topic, kafka_partition, kafka_offset, count(*) as n
from events
group by 1, 2, 3
having count(*) > 1
