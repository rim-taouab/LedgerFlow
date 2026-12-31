-- Current state per product. Grain: one row per product_id.
{{ config(materialized="incremental", unique_key="product_id", incremental_strategy="delete+insert") }}

{{ current_state(ref("stg_products"), "product_id") }}
