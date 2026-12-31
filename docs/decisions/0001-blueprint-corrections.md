# 0001 — Blueprint corrections adopted from the roadmap review

- Status: accepted
- Date: 2026-12-31

## Context

The original blueprint (`BUILD_STEPS.md`) was reviewed in `ROADMAP.md`. The review
found several things that would break the build or produce wrong numbers. This record
captures the corrections we are building against so they are not re-litigated later.

## Decision

Adopt the roadmap's "Must fix" and key "Should change" items:

1. `decimal.handling.mode=string` for Debezium NUMERIC, cast in dbt (binary default is unusable).
2. `REPLICA IDENTITY FULL` on the five business tables, for full `before` images.
3. Add `order_items` to link `orders` and `products`.
4. Store and order row changes by **Postgres LSN**, never by ingestion/source timestamp.
5. Keep an `is_deleted` flag through the models; filter deletes in marts, not earlier.
6. Deduplicate on transport identity (topic, partition, offset) **and** logical identity
   (table, key, LSN, operation).
7. Delete tombstones (null value) are skipped and committed — never sent to the DLQ.
8. `created_at` and `updated_at` on every table.
9. Land batches as files; DuckDB reads them locally, Snowflake loads via PUT + COPY.
10. Separate `ops` database for lag/DLQ/run metrics.
11. Heartbeat for the replication slot + a WAL size limit, so an idle connector can't fill disk.
12. Build status history from CDC events, not dbt snapshots.
13. `orchestration/platform_orchestration/` (not `dagster/`) so the folder can't shadow the package.
14. Key-pair auth for Snowflake service users.

## Consequences

- Idempotency, tests and CI are built from Phase 0, not bolted on later.
- Delivery is at-least-once with idempotent downstream processing. We never claim exactly-once.
