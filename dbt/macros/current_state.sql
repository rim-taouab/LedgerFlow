{#-
  Current state of an entity from its CDC event stream.

  Incremental merge on the entity key: only reprocess recently-landed events
  (overlap window on ingested_at), but fold in the existing rows for the affected
  keys so an out-of-order OLD event can never overwrite a NEWER one — the winner
  is always the highest source_lsn (then kafka_offset). Deleted entities are kept
  with is_deleted = true; marts filter them out.

  Staging already emits exactly the entity's output columns, so a generic
  select * works and keeps new rows and the existing table union-compatible.
-#}
{% macro current_state(staging_ref, key_column) -%}
with new_events as (
    select * from {{ staging_ref }}
    {% if is_incremental() -%}
    where ingested_at >= coalesce(
        (select max(ingested_at) from {{ this }}), timestamp '1900-01-01'
    ) - to_minutes({{ var('recency_grace_minutes', 60) }})
    {%- endif %}
),

combined as (
    select * from new_events
    {% if is_incremental() -%}
    union all by name
    select * from {{ this }}
    where {{ key_column }} in (select {{ key_column }} from new_events)
    {%- endif %}
),

ranked as (
    select
        *,
        row_number() over (
            partition by {{ key_column }}
            order by source_lsn desc nulls last, kafka_offset desc
        ) as _rn
    from combined
)

select * exclude (_rn) from ranked where _rn = 1
{%- endmacro %}
