"""Pipeline metrics, written to the `ops` database.

Metrics are observability, not the data path: a metrics write never blocks or
fails landing. If ops is unreachable the writer degrades to a no-op with a single
warning. The consumer still commits offsets only after durable landing.

Tables (schema `pipeline`) are created idempotently on start.
"""

from __future__ import annotations

import sys

DDL = """
CREATE SCHEMA IF NOT EXISTS pipeline;

CREATE TABLE IF NOT EXISTS pipeline.consumer_batches (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    source_table  TEXT        NOT NULL,
    topic         TEXT        NOT NULL,
    partition     INTEGER     NOT NULL,
    first_offset  BIGINT      NOT NULL,
    last_offset   BIGINT      NOT NULL,
    record_count  INTEGER     NOT NULL,
    duration_ms   INTEGER     NOT NULL
);

CREATE TABLE IF NOT EXISTS pipeline.consumer_lag (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    measured_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    topic           TEXT        NOT NULL,
    partition       INTEGER     NOT NULL,
    current_offset  BIGINT      NOT NULL,
    log_end_offset  BIGINT      NOT NULL,
    lag             BIGINT      NOT NULL
);

CREATE TABLE IF NOT EXISTS pipeline.dlq_events (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    dead_lettered_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    original_topic   TEXT        NOT NULL,
    partition        INTEGER     NOT NULL,
    "offset"         BIGINT      NOT NULL,
    error            TEXT        NOT NULL
);

CREATE TABLE IF NOT EXISTS pipeline.heartbeat (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    observed_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    source_beat_at TIMESTAMPTZ
);
"""


class MetricsWriter:
    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._conn = None
        self._disabled = False
        self._connect_and_init()

    def _connect_and_init(self) -> None:
        try:
            import psycopg

            self._conn = psycopg.connect(self._dsn, autocommit=True)
            with self._conn.cursor() as cur:
                cur.execute(DDL)
        except Exception as exc:  # noqa: BLE001
            self._warn(f"metrics disabled (ops unreachable): {exc}")
            self._disabled = True

    def _warn(self, msg: str) -> None:
        print(f"[metrics] WARNING: {msg}", file=sys.stderr)

    def _execute(self, sql: str, params: tuple) -> None:
        if self._disabled or self._conn is None:
            return
        try:
            with self._conn.cursor() as cur:
                cur.execute(sql, params)
        except Exception as exc:  # noqa: BLE001
            self._warn(f"metric write failed: {exc}")

    def record_batch(
        self,
        *,
        source_table: str,
        topic: str,
        partition: int,
        first_offset: int,
        last_offset: int,
        record_count: int,
        duration_ms: int,
    ) -> None:
        self._execute(
            "INSERT INTO pipeline.consumer_batches "
            "(source_table, topic, partition, first_offset, last_offset, "
            "record_count, duration_ms) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s)",
            (source_table, topic, partition, first_offset, last_offset, record_count, duration_ms),
        )

    def record_lag(
        self, *, topic: str, partition: int, current_offset: int, log_end_offset: int
    ) -> None:
        lag = max(log_end_offset - current_offset, 0)
        self._execute(
            "INSERT INTO pipeline.consumer_lag "
            "(topic, partition, current_offset, log_end_offset, lag) VALUES (%s, %s, %s, %s, %s)",
            (topic, partition, current_offset, log_end_offset, lag),
        )

    def record_dlq(self, *, original_topic: str, partition: int, offset: int, error: str) -> None:
        self._execute(
            'INSERT INTO pipeline.dlq_events (original_topic, partition, "offset", error) '
            "VALUES (%s, %s, %s, %s)",
            (original_topic, partition, offset, error),
        )

    def record_heartbeat(self, *, source_beat_at: str | None) -> None:
        self._execute(
            "INSERT INTO pipeline.heartbeat (source_beat_at) VALUES (%s)",
            (source_beat_at,),
        )

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
