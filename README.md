# LedgerFlow

A real-time Change Data Capture (CDC) data platform. Every row written to an
operational PostgreSQL database is streamed — reliably and in order — into an
analytics warehouse, where dbt turns the raw change stream into clean,
deduplicated marts.

```
PostgreSQL ─► Debezium ─► Redpanda ─► Python consumer ─► landing files (NDJSON)
                                                           ├─► DuckDB   (local / CI)
                                                           └─► Snowflake (PUT + COPY)
                                                                 └─► dbt ─► marts
```

The source is a small e-commerce schema (customers, products, orders, order
items, payments). Debezium reads Postgres' logical replication stream and
publishes one message per row change to Redpanda (a Kafka-compatible broker). A
Python consumer lands those messages as append-only NDJSON files, and dbt
models them into dimensions and facts. DuckDB is the runnable warehouse today
(locally and in CI); Snowflake is the cloud target the models and loaders are
built to also run against.

## Delivery guarantees

These are the invariants the pipeline is built around:

- **At-least-once** delivery with **idempotent** downstream processing — *not*
  exactly-once. A crash may replay records; it must never lose or reorder them.
- Kafka offsets are committed **only after** a batch is durably landed to disk
  (or a bad event is safely in the dead-letter queue).
- Raw data is **append-only**. Deduplication and latest-state are resolved
  downstream in dbt, never by mutating what landed.
- Row changes are ordered by the source **LSN** (log sequence number), never by
  ingestion time — an older change can never overwrite a newer one.
- **Synthetic data only.** No secrets or keys in git; record contents are never
  logged.

## How it works

| Stage | What happens |
|-------|--------------|
| **Source** | Postgres with `wal_level=logical` and `REPLICA IDENTITY FULL` on the business tables, so every change carries its full before-image. An `updated_at` trigger and `CHECK` constraints keep the data honest. |
| **Capture** | A Debezium connector (`pgoutput`) streams inserts/updates/deletes to `cdc.public.*` topics. Decimals are emitted as strings, deletes produce tombstones, and a heartbeat keeps the replication slot advancing. Runs as a least-privilege replication role. |
| **Transport** | Redpanda holds the change topics (3 partitions each) plus a `cdc.dlq` dead-letter topic. |
| **Landing** | The consumer validates each event against a schema, micro-batches, and writes NDJSON atomically (temp → fsync → rename). Offsets commit only after the batch is on disk; malformed events are dead-lettered and can be replayed. Pipeline metrics are written to an `ops` database. |
| **Warehouse** | dbt reads the landing files and builds `raw → staging → intermediate → marts`. Transport duplicates (topic/partition/offset) and logical duplicates (table/key/LSN/operation) are removed; latest state is the highest LSN; deletes are kept as `is_deleted = true`. |

## Quickstart

**Prerequisites:** Docker Desktop, Python 3.13 (dbt's dependency tree does not
yet support 3.14), and `make`.

```bash
cp .env.example .env     # synthetic local values; .env is git-ignored
make install             # create .venv, install dev + dbt dependencies

make up                  # start Postgres + Redpanda + Console + Debezium Connect
make connector           # create the CDC role, topics and Debezium connector
make generate            # produce synthetic inserts/updates/deletes
make consume             # land the change stream to data/landing/ (Ctrl-C to stop)
make dbt-build           # build + test the dbt marts in DuckDB
```

Then explore the result:

- **Redpanda Console** — browse topics and messages at <http://localhost:8080>.
- **Source database** — connect any Postgres client to `localhost:5433`
  (database `shop`, user `app`). Port **5433** avoids clashing with a local
  Postgres on 5432.
- **Warehouse** — open `dbt/ledgerflow.duckdb` with any DuckDB client and query
  `dim_customers`, `fct_orders`, `mart_daily_revenue`, …

`make down` stops the stack and keeps data; `make reset` wipes Postgres,
Redpanda, the landing files and the warehouse together (offsets and LSNs
restart, so they must be wiped as a unit).

## Commands

| Command | What it does |
|---------|--------------|
| `make install` | Create the `.venv` and install dev + dbt dependencies |
| `make lint` | `ruff` lint + format check |
| `make test` | Run the Python test suite (`pytest`) |
| `make up` / `down` | Start / stop the Docker stack |
| `make reset` | Wipe Postgres, Redpanda, landing files and the warehouse |
| `make generate` | Run the synthetic data generator (`ARGS="--seed 1 --events 300"`) |
| `make connector` | Register/update the CDC role, topics and connector (idempotent) |
| `make consume` | Run the consumer: land events + dead-letter bad ones |
| `make replay` | Replay dead-lettered events to their original topic |
| `make dbt-build` | Build + test all dbt models against the live landing files |
| `make dbt-ci` | Build + test dbt on committed fixtures (no live stack needed) |

## Layout

| Path | Purpose |
|------|---------|
| `postgres/` | Source DB schema (`init.sql`) + synthetic seed generator |
| `debezium/` | Connector config, topic creation, idempotent setup script |
| `ingestion/` | Kafka consumer, atomic landing, DLQ, replay, loaders, metrics |
| `dbt/` | `raw → staging → intermediate → marts` models, macros, tests, CI fixtures |
| `orchestration/platform_orchestration/` | Orchestration assets & schedules |
| `monitoring/` | Dashboards |
| `docs/decisions/` | Architecture decision records (ADRs) |

## The dbt layer

```
raw_cdc_events          reads data/landing/*/*.jsonl with explicit column types
  └─ stg_*              cast types, extract JSON fields, keep transport metadata
       └─ int_*         dedup (transport then logical), latest-state by LSN,
          │             deletes flagged is_deleted; incremental delete+insert
          └─ dim_* / fct_* / mart_daily_revenue
```

- **Marts:** `dim_customers` (email excluded), `dim_products`, `fct_orders`,
  `fct_order_items`, `fct_payments`, and `mart_daily_revenue` (revenue =
  succeeded payments by UTC day). `int_order_status_history` reconstructs each
  order's status timeline from the full event stream.
- **Warehouse-specific SQL** (JSON extraction, dedup, latest-state) lives in
  macros using `adapter.dispatch`, so the same models run on both DuckDB and
  Snowflake.

## Testing & CI

- **Python:** `pytest` unit tests (pure logic), fixture tests over real captured
  CDC events, and broker-guarded integration tests (they auto-skip when no
  Redpanda is reachable, so CI stays Docker-free).
- **dbt:** schema tests (unique, not_null, accepted_values, relationships) plus
  singular tests for duplicate event identity, impossible status transitions,
  email leaking into marts, and landing freshness.
- **GitHub Actions** runs `ruff`, `pytest`, and `dbt build` on committed
  fixtures on every push and PR. The fixtures deliberately include a transport
  duplicate, an out-of-order (older-LSN) update, and a created-then-deleted row,
  so the build itself proves the dedup, ordering and delete handling.

## Design notes

Architecture decisions are recorded in `docs/decisions/`. The working rules the
project holds itself to are in `CLAUDE.md`.
