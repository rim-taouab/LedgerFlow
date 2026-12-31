-- Current state per customer (highest source_lsn wins). Deleted rows are kept
-- with is_deleted = true. Grain: one row per customer_id.
{{ config(materialized="incremental", unique_key="customer_id", incremental_strategy="delete+insert") }}

{{ current_state(ref("stg_customers"), "customer_id") }}
