"""The CDC consumer: reads change events and lands them to files, at-least-once.

Guarantee: offsets are committed only AFTER the batch is durably landed and any
bad events are confirmed in the DLQ. A crash between landing and commit causes
re-processing (duplicates, which dbt removes), never loss.

Per message:
  - tombstone (null value) -> skip, but advance the commit offset past it
  - heartbeat topic         -> skip, record a heartbeat metric, advance offset
  - invalid envelope        -> DLQ (confirmed before commit), advance offset
  - valid business event    -> buffer for landing

Flush (by record count or time): land each topic-partition's buffer, flush the
DLQ, commit offsets, then write best-effort metrics.
"""

from __future__ import annotations

import signal
import time

from confluent_kafka import Consumer, TopicPartition

from ingestion.config import HEARTBEAT_TABLE, Config, table_from_topic
from ingestion.dlq import DeadLetterQueue
from ingestion.loader import LandingBatch, Loader
from ingestion.metrics import MetricsWriter
from ingestion.records import LandingRecord
from ingestion.retry import with_retry
from ingestion.validation import InvalidEvent, parse_event

TP = tuple[str, int]  # (topic, partition)


class CDCConsumer:
    def __init__(
        self,
        config: Config,
        loader: Loader,
        dlq: DeadLetterQueue,
        metrics: MetricsWriter,
        topics: list[str] | None = None,
    ) -> None:
        self.config = config
        self.loader = loader
        self.dlq = dlq
        self.metrics = metrics
        self.topics = topics if topics is not None else config.all_topics
        self._consumer = Consumer(config.kafka_config())
        self._running = True

        # Per-batch state.
        self._buffers: dict[TP, list[LandingRecord]] = {}
        self._commit_offset: dict[TP, int] = {}  # highest offset seen (any kind)
        self._buffered_records = 0
        self._last_flush = time.monotonic()

    # -- lifecycle -----------------------------------------------------------
    def install_signal_handlers(self) -> None:
        def _stop(_signum: int, _frame: object) -> None:
            self._running = False

        # signal.signal only works on the main thread; skip it elsewhere (tests).
        try:
            signal.signal(signal.SIGTERM, _stop)
            signal.signal(signal.SIGINT, _stop)
        except ValueError:
            pass

    def _on_revoke(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        # Flush durable work and commit before we lose the partitions, so we
        # minimise reprocessing. If that fails, discard: redelivery is safe.
        try:
            self._flush()
        except Exception:  # noqa: BLE001
            self._reset_batch()

    def run(self) -> None:
        self.install_signal_handlers()
        self._consumer.subscribe(self.topics, on_revoke=self._on_revoke)
        try:
            while self._running:
                msg = self._consumer.poll(self.config.poll_timeout)
                if msg is not None:
                    if msg.error():
                        # Transient fetch errors: let librdkafka recover on the
                        # next poll. (EOF is disabled in config.)
                        continue
                    self._handle(msg)
                if self._should_flush():
                    self._flush()
            # Graceful shutdown (SIGTERM/SIGINT): land and commit what we have.
            self._flush()
        finally:
            self._consumer.close()
            self.metrics.close()

    # -- message handling ----------------------------------------------------
    def _handle(self, msg: object) -> None:
        topic = msg.topic()
        partition = msg.partition()
        offset = msg.offset()
        tp: TP = (topic, partition)

        # Always advance the commit offset, even for skipped messages.
        self._commit_offset[tp] = max(self._commit_offset.get(tp, -1), offset)

        table = table_from_topic(topic)
        value = msg.value()

        # Tombstone: null value. Skip, never dead-letter.
        if value is None:
            return

        # Heartbeat: skip landing, record a heartbeat metric.
        if table == HEARTBEAT_TABLE:
            self._record_heartbeat(value)
            return

        try:
            record = parse_event(
                topic=topic,
                partition=partition,
                offset=offset,
                key=msg.key(),
                value=value,
            )
        except InvalidEvent as exc:
            self.dlq.send(
                original_topic=topic,
                partition=partition,
                offset=offset,
                key=msg.key(),
                raw_value=value,
                error=str(exc),
            )
            self.metrics.record_dlq(
                original_topic=topic, partition=partition, offset=offset, error=str(exc)
            )
            return

        self._buffers.setdefault(tp, []).append(record)
        self._buffered_records += 1

    def _record_heartbeat(self, value: bytes) -> None:
        import json

        beat_at = None
        try:
            payload = json.loads(value)
            after = payload.get("after") or {}
            beat_at = after.get("beat_at")
        except (ValueError, AttributeError):
            pass
        self.metrics.record_heartbeat(source_beat_at=beat_at)

    # -- flushing ------------------------------------------------------------
    def _should_flush(self) -> bool:
        if not self._commit_offset:
            return False
        if self._buffered_records >= self.config.batch_max_records:
            return True
        return (time.monotonic() - self._last_flush) >= self.config.batch_max_seconds

    def _flush(self) -> None:
        if not self._commit_offset:
            return

        started = time.monotonic()

        # 1. Land each partition's buffered records (durable). Retry transient IO.
        for tp, records in self._buffers.items():
            if not records:
                continue
            topic, partition = tp
            offsets = [r.kafka_offset for r in records]
            batch = LandingBatch(
                table=table_from_topic(topic),
                topic=topic,
                partition=partition,
                first_offset=min(offsets),
                last_offset=max(offsets),
                records=records,
            )
            with_retry(lambda b=batch: self.loader.land(b), attempts=5, base_delay=0.2)

        # 2. Confirm all DLQ writes before committing (durable).
        with_retry(lambda: self.dlq.flush(), attempts=5, base_delay=0.2)

        # 3. Commit offsets (next offset = highest seen + 1), synchronously.
        commit_tps = [
            TopicPartition(topic, partition, off + 1)
            for (topic, partition), off in self._commit_offset.items()
        ]
        self._commit(commit_tps)

        # 4. Best-effort metrics (never blocks the data path).
        duration_ms = int((time.monotonic() - started) * 1000)
        self._write_batch_and_lag_metrics(duration_ms)

        self._reset_batch()

    def _commit(self, commit_tps: list[TopicPartition]) -> None:
        # Seam: a single place offsets are committed (overridable in tests to
        # simulate a crash between landing and commit).
        self._consumer.commit(offsets=commit_tps, asynchronous=False)

    def _write_batch_and_lag_metrics(self, duration_ms: int) -> None:
        for tp, records in self._buffers.items():
            if not records:
                continue
            topic, partition = tp
            offsets = [r.kafka_offset for r in records]
            self.metrics.record_batch(
                source_table=table_from_topic(topic),
                topic=topic,
                partition=partition,
                first_offset=min(offsets),
                last_offset=max(offsets),
                record_count=len(records),
                duration_ms=duration_ms,
            )
        for (topic, partition), off in self._commit_offset.items():
            try:
                _low, high = self._consumer.get_watermark_offsets(
                    TopicPartition(topic, partition), timeout=2.0, cached=False
                )
            except Exception:  # noqa: BLE001
                continue
            self.metrics.record_lag(
                topic=topic, partition=partition, current_offset=off + 1, log_end_offset=high
            )

    def _reset_batch(self) -> None:
        self._buffers.clear()
        self._commit_offset.clear()
        self._buffered_records = 0
        self._last_flush = time.monotonic()


def main() -> None:
    config = Config()
    loader_impl: Loader
    from ingestion.loader import FileLoader

    loader_impl = FileLoader(config.landing_dir)
    dlq = DeadLetterQueue(config.producer_config(), config.dlq_topic)
    metrics = MetricsWriter(config.ops_dsn)

    print(
        f"consumer starting: group={config.group_id} topics={config.all_topics} "
        f"landing={config.landing_dir}"
    )
    CDCConsumer(config, loader_impl, dlq, metrics).run()


if __name__ == "__main__":
    main()
