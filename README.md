# LedgerFlow

A real-time Change Data Capture (CDC) data platform.

```
PostgreSQL ─► Debezium ─► Redpanda ─► Python consumer ─► landing files
                                                           ├─► DuckDB  (local / CI)
                                                           └─► Snowflake (PUT + COPY)
                                                                 └─► dbt ─► Dagster + Streamlit
```

## Delivery guarantees

- **At-least-once** delivery with **idempotent** downstream processing. Not exactly-once.
- Kafka offsets are committed **only after** a batch is durably landed (or a bad event is in the DLQ).
- Raw data is **append-only**; deduplication and latest-state are resolved in dbt.
- Row changes are ordered by **source LSN**, never by ingestion time.
- Synthetic data only; no secrets in git; record contents are never logged.

## Quickstart (Phase 0)

```bash
cp .env.example .env     # fill in local values
make install             # create .venv and install dev deps
make lint test           # ruff + pytest
```

`make up | down | reset | generate | connector` arrive in Phases 1–2.

## Layout

| Path | Purpose |
|------|---------|
| `postgres/` | source DB schema + seed generator |
| `debezium/` | connector config + topic scripts |
| `ingestion/` | Kafka consumer, landing, DLQ, loaders |
| `dbt/` | staging → intermediate → marts |
| `orchestration/platform_orchestration/` | Dagster assets & schedules |
| `monitoring/` | Streamlit dashboards |
| `docs/decisions/` | architecture decision records |

## Build plan

See `BUILD_STEPS.md` (phases), `ROADMAP.md` (schedule), `CLAUDE.md` (working rules).

> Status: **Phase 0 — repository scaffolding.**
