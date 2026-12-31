# Project: realtime-data-platform

Portfolio CDC pipeline: PostgreSQL -> Debezium -> Redpanda -> Python consumer -> landing files -> DuckDB (local) or Snowflake -> dbt -> Dagster / Streamlit.
The step-by-step plan is in BUILD_STEPS.md.

## How to work
- Do one phase at a time. Run its "Verify" checks, show me the output, commit, then stop and wait.
- Never say something works without having run it. If you cannot run it, say so.
- Check current official docs for versions and config names. Pin exact image tags and Python packages.
- Ask before changing the architecture. Record decisions in docs/decisions/.
- Do not create cloud accounts or spend money. Tell me what to do and wait.

## Rules that must hold
- Delivery is at-least-once with idempotent downstream processing. Never claim exactly-once.
- Commit Kafka offsets only after the batch is durably landed (or the bad event is in the DLQ).
- Raw data is append-only. Deduplication and latest state happen in dbt.
- Order changes to a row by source LSN, never by ingestion time.
- Synthetic data only. No secrets or keys in git. Do not log record contents.
- Tests are written in the same phase as the code.

## Commands (keep this list current)
make up | down | reset | generate | test | lint
`make reset` wipes Postgres, Redpanda, landing files and the warehouse raw data together, because offsets and LSNs restart.
