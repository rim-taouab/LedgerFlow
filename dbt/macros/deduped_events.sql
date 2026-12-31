{#-
  Deduplicated raw events for one source table, in two passes:
    1. transport duplicates: the same physical message delivered twice
       (identical kafka_topic, kafka_partition, kafka_offset).
    2. logical duplicates: the same source change published more than once
       (identical source_table, record_key, source_lsn, operation).
  Still one row per real change event; latest-state selection happens later.
-#}
{% macro deduped_events(table_name) -%}
with src as (
    select * from {{ ref('raw_cdc_events') }}
    where source_table = '{{ table_name }}'
),

transport_deduped as (
    select * exclude (_t_rn) from (
        select *, row_number() over (
            partition by kafka_topic, kafka_partition, kafka_offset
            order by source_lsn
        ) as _t_rn
        from src
    ) where _t_rn = 1
),

logical_deduped as (
    select * exclude (_l_rn) from (
        select *, row_number() over (
            partition by source_table, record_key, source_lsn, operation
            order by kafka_offset
        ) as _l_rn
        from transport_deduped
    ) where _l_rn = 1
)
-- The model appends its own `select ... from logical_deduped`.
{%- endmacro %}
