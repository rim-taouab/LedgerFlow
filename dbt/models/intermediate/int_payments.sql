-- Current state per payment. Grain: one row per payment_id.
{{ config(materialized="incremental", unique_key="payment_id", incremental_strategy="delete+insert") }}

{{ current_state(ref("stg_payments"), "payment_id") }}
