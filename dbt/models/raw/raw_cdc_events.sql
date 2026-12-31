-- All CDC events from the landing files, one typed relation (the landing schema
-- is uniform across tables). Append-only; deduplication happens downstream.
{{ config(materialized="view") }}

{{ read_landing_events() }}
