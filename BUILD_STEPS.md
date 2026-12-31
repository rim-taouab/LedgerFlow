# Build steps

Stack: Python (confluent-kafka, pydantic, pytest, ruff), Docker Compose, PostgreSQL, Debezium on Kafka Connect, Redpanda, DuckDB, Snowflake, dbt, Dagster, Streamlit.

## Phase 0: repository
1. Check Docker, Compose, Python and make are installed. Report what is missing.
2. Create: `postgres/ debezium/ ingestion/{tests} dbt/ orchestration/platform_orchestration/ monitoring/ docs/decisions/ .github/workflows/`.
3. Add `.gitignore` (.env, *.p8, data/), `.env.example`, `Makefile`, `pyproject.toml`, README stub.
4. CI: ruff and pytest on each push.

**Verify:** `make lint test` passes.

## Phase 1: source database and infrastructure
1. Compose services with health checks and named volumes: postgres (`wal_level=logical`, `max_slot_wal_keep_size` set), redpanda, redpanda console, kafka connect with Debezium.
2. `postgres/init.sql`, database `shop`:
   - customers(customer_id, email, country, status, created_at, updated_at)
   - products(product_id, name, category, price, created_at, updated_at)
   - orders(order_id, customer_id, status, total_amount, currency, created_at, updated_at)
   - order_items(order_item_id, order_id, product_id, quantity, unit_price, created_at, updated_at)
   - payments(payment_id, order_id, amount, payment_status, processed_at, created_at, updated_at)
   - debezium_heartbeat(id, beat_at)
3. Money is NUMERIC(12,2); times are TIMESTAMPTZ. Add primary and foreign keys, status CHECK constraints, an `updated_at` trigger, and `REPLICA IDENTITY FULL` on the five business tables.
4. Deleting an order cascades to items and payments. Customers and products with references cannot be deleted.
5. Create a second database `ops` for pipeline metrics.
6. `seed_generator.py`: seeded randomness; `--rate`, `--duration`; inserts, valid status transitions, price changes, deletes. An order's total equals the sum of its items.

**Verify:** `make reset up generate` works from clean; show row counts.

## Phase 2: CDC
1. `debezium/connector-config.json`: PostgresConnector, `plugin.name=pgoutput`, `topic.prefix=cdc`, `table.include.list` (all six tables), `publication.autocreate.mode=filtered`, `snapshot.mode=initial`, `decimal.handling.mode=string`, `tombstones.on.delete=true`, `heartbeat.interval.ms`, `heartbeat.action.query` (updates the heartbeat table), JSON converters with `schemas.enable=false`.
2. Use a dedicated Postgres user with only replication and the needed grants. Inject its password from the environment.
3. Create topics explicitly (3 partitions, set retention) from a versioned script, including `cdc.dlq`.
4. `make connector` registers or updates the connector and is safe to run twice.
5. Save real sample events (c, u, d, r, tombstone) as test fixtures.

**Verify:** show one event of each type with string decimals, `source.lsn` and a full `before` image. Restart Connect, change a row, confirm it arrives.

## Phase 3: consumer and landing
1. `config.py`, `validation.py`: envelope models per table. Ignore heartbeat events.
2. Record fields: source_table, record_key, operation, source_ts, source_lsn, source_tx_id, ingested_at, kafka_topic, kafka_partition, kafka_offset, before_data, after_data, raw_payload.
3. `consumer.py`: `enable.auto.commit=false`; micro-batch by size or time; handle rebalance and SIGTERM by flushing or discarding uncommitted work.
4. Landing: newline-delimited JSON in `data/landing/<table>/`, file name from topic, partition, first and last offset. Write to a temp file, fsync, rename. Then commit offsets.
5. `retry.py`: bounded exponential backoff for transient errors. If retries run out, exit without committing.
6. Invalid events go to `cdc.dlq` with payload, error, topic, partition, offset. Confirm the DLQ write before committing. Tombstones are skipped, not dead-lettered.
7. `replay_dlq.py`: republish selected events to the original topic with the original key. Document that a replayed old event must not overwrite newer state (LSN ordering handles it).
8. Write heartbeat, lag, batch and DLQ metrics to `ops`.
9. Keep the loader behind an interface so Snowflake is a second implementation.

**Verify (automated):** kill the consumer between landing and commit, restart, confirm no loss; duplicates are allowed. Send a malformed payload and confirm it reaches the DLQ. Replay it.

## Phase 4: dbt on DuckDB
1. Raw source reads the landing files with explicit column types. Handle the no-files-yet case.
2. Keep warehouse-specific JSON extraction in macros using adapter dispatch.
3. staging: cast types, extract fields, keep metadata.
4. intermediate: remove transport duplicates (topic, partition, offset), then logical ones (table, key, LSN, operation). Latest state = highest LSN, then offset. Keep deleted rows with `is_deleted=true`, taking the key from the record key.
5. Incremental models merge on the entity key, select by load time with an overlap window, and never let an older LSN replace a newer one.
6. `int_order_status_history` from all events (replaces dbt snapshots).
7. marts: dim_customers, dim_products, fct_orders, fct_order_items, fct_payments, mart_daily_revenue. Define revenue (successful payments, by UTC day) and the grain of each model. Keep email out of the marts.
8. Tests: unique, not_null, accepted_values, relationships (warn, or ignore very recent rows), duplicate event identity, impossible status transitions, freshness.
9. CI runs `dbt build` on fixtures.

**Verify:** stop the generator, drain lag, run dbt. Counts and revenue match Postgres. Update and delete a row and show the marts follow. Running dbt twice and a full refresh give the same result. Feed events out of order and duplicated; result is unchanged.

## Phase 5: Snowflake
**Human step first:** I create the account (30-day trial starts at sign-up) and confirm. Then you give me the SQL to run for setup.
1. XS warehouse, `AUTO_SUSPEND=60`, resource monitor with a low credit limit.
2. Roles: ingest (write RAW), transform (read RAW, write models), dashboard (read marts and monitoring only). Key-pair auth; keys stay out of git.
3. `RAW.CDC_EVENTS` with the Phase 3 fields, VARIANT for before, after and payload, plus `LOADED_AT` set at load time.
4. `snowflake_loader.py`: PUT the landing file to an internal stage, COPY INTO, then commit offsets. COPY load history helps with re-sent files but does not replace dbt deduplication.
5. Default flush every 5 minutes; 30 seconds only in demo mode.
6. Add the Snowflake dbt target and macros.

**Verify:** same dbt tests pass. Make Snowflake unreachable, see bounded retries, restore, confirm recovery with no loss. Report credits used.

## Phase 6: orchestration and monitoring
1. Dagster: dbt assets, schedule, reconciliation job, freshness checks. It does not run the consumer.
2. Reconciliation: compare counts and sums up to a known LSN, or with the generator paused. Store results in `ops`.
3. Streamlit pages: overview (throughput, p95 latency from source_ts to load time), Kafka (lag, DLQ), warehouse (loads, usage), dbt (runs, test failures), business (orders, revenue, payment success, cancellations). Cache queries; no tight auto-refresh against Snowflake.
4. Thresholds with visible alerts for lag, latency, DLQ, freshness, reconciliation and replication slot size.

**Verify:** slow the consumer and see lag alert; stop it and see it flagged; restart Redpanda and see recovery.

## Phase 7: delivery
1. Schema change test: add a column, then rename one. Document what is accepted and what goes to the DLQ.
2. CI: lint, tests, dbt build on DuckDB, Compose smoke test.
3. `docs/architecture.md` (diagram), `runbook.md`, `demo-script.md`, decision records.
4. README: goals, setup, running, failure behaviour, delivery semantics, costs, limitations.
5. List screenshots and a demo recording for me to capture.

**Verify:** follow the README from a fresh clone and fix every gap.
