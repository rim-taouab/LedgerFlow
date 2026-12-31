-- Order status history, built from every order change event (not dbt snapshots,
-- which would miss changes between runs). One row per order status event, with
-- the previous status via a window over source_lsn. Deletes carry no status and
-- are excluded. Grain: one row per (order_id, source_lsn).
{{ config(materialized="table") }}

with events as (
    select
        order_id,
        operation,
        status,
        source_lsn,
        source_ts,
        kafka_partition,
        kafka_offset,
        ingested_at
    from {{ ref("stg_orders") }}
    where operation <> 'd'
),

ordered as (
    select
        *,
        lag(status) over (
            partition by order_id order by source_lsn, kafka_offset
        ) as previous_status
    from events
)

select
    order_id,
    previous_status,
    status,
    operation,
    source_lsn,
    source_ts,
    kafka_partition,
    kafka_offset,
    ingested_at
from ordered
