-- Freshness: warn (not fail) if the newest landed event is older than the
-- window. Severity is warn because fixtures and paused pipelines are expected to
-- look stale; in a live run this surfaces a stalled consumer.
{{ config(severity="warn") }}

{% set max_age_hours = var("freshness_max_age_hours", 24) %}

select
    max(cast(ingested_at as timestamp)) as newest_event,
    cast(now() as timestamp) as checked_at
from {{ ref("raw_cdc_events") }}
having max(cast(ingested_at as timestamp)) is null
    or max(cast(ingested_at as timestamp)) < cast(now() as timestamp) - to_hours({{ max_age_hours }})
