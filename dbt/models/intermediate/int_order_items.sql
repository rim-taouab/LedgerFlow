-- Current state per order item. Grain: one row per order_item_id.
{{ config(materialized="incremental", unique_key="order_item_id", incremental_strategy="delete+insert") }}

{{ current_state(ref("stg_order_items"), "order_item_id") }}
