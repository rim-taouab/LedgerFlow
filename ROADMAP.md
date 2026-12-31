# Real-Time CDC Data Platform: review and roadmap

## Verdict
The blueprint is good: raw append-only landing, at-least-once delivery with idempotent downstream processing, and no "exactly once" claims. Keep that. The changes below fix things that would break the build or quietly give wrong numbers.

## Must fix
| # | Issue in the blueprint | Change |
|---|---|---|
| 1 | Debezium's default for NUMERIC is a binary encoding, so `AFTER_DATA:total_amount::NUMBER` will not work | `decimal.handling.mode=string`, then cast in dbt |
| 2 | Default Postgres replica identity does not give full `before` images, unlike the example envelope | `REPLICA IDENTITY FULL` on captured tables |
| 3 | No link between `orders` and `products` | Add `order_items` |
| 4 | Ordering by source timestamp plus offset can tie or mislead | Store and order by the Postgres LSN |
| 5 | An incremental latest-state model that filters out deletes leaves the old row in the target | Keep an `is_deleted` flag; filter in marts |
| 6 | topic + partition + offset misses the same source change published twice at different offsets | Also deduplicate on table + key + LSN + operation |
| 7 | Delete tombstones (null value) are not handled in the consumer design | Skip them and commit; never send to the DLQ |
| 8 | `payments` and `customers` lack `updated_at` | `created_at` and `updated_at` on every table |

## Should change
| # | Change | Why |
|---|---|---|
| 9 | Land batches as files; DuckDB reads them locally, Snowflake loads them with PUT + COPY | Gives the local-only path, lets CI run without cloud secrets, avoids DuckDB write locks |
| 10 | Start Snowflake in week 5, not week 3 | The trial lasts 30 days or until $400 of credit is used |
| 11 | Flush to Snowflake every 5 min by default (30 s only for demos), XS warehouse, 60 s auto-suspend, resource monitor | Frequent small loads stop the warehouse from ever suspending |
| 12 | Idempotency, tests and CI from the start, not weeks 5 and 6 | They shape the design |
| 13 | Heartbeat for the replication slot, plus a WAL size limit | An idle or stopped connector can fill the disk with WAL |
| 14 | Build history from CDC events instead of dbt snapshots | Snapshots miss changes between runs |
| 15 | Rename `orchestration/dagster/` | A folder called `dagster` can shadow the Python package |
| 16 | Tolerate late-arriving parents in relationship tests | Topics are independent, so an order can land before its customer |
| 17 | Separate `ops` database for lag, DLQ and run metrics | The dashboard needs somewhere to read them |
| 18 | Key-pair authentication for Snowflake service users | Snowflake is phasing out password-only sign-in (trial accounts are exempt) |

## Left out on purpose
Flink, Iceberg, Terraform, OpenLineage and a schema registry. After the core works, a schema registry is the most useful one to add.

## Roadmap (7 weeks, one more than the blueprint)
| Week (2027) | Phase | Done when |
|---|---|---|
| Jan 4–10 | 0–1: repo, CI, source database, generator | `make up` and `make generate` work from a clean clone |
| Jan 11–17 | 2: CDC | Insert, update and delete show up in Redpanda with decimals, LSN and before image |
| Jan 18–24 | 3: consumer and file landing | Kill and replay tests lose nothing; bad events reach the DLQ |
| Jan 25–31 | 4: dbt on DuckDB | Marts match the source, including deletes |
| Feb 1–7 | 5: Snowflake | Same dbt tests pass on Snowflake |
| Feb 8–14 | 6: Dagster, monitoring, reconciliation | Failures are visible and recoverable |
| Feb 15–21 | 7: delivery | A reviewer can reproduce the demo |

Weeks assume part-time work; adjust to your pace. If you are short of time, cut dashboard pages first, never the failure tests.
