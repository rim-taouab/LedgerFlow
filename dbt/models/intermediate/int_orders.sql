-- Current state per order. Grain: one row per order_id.
{{ config(materialized="incremental", unique_key="order_id", incremental_strategy="delete+insert") }}

{{ current_state(ref("stg_orders"), "order_id") }}
