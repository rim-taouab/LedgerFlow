"""Dead-letter queue for events that fail validation.

Each dead-lettered message records the error and the original coordinates
(topic, partition, offset) plus the raw payload, so it can be inspected and
replayed. The consumer confirms the DLQ write (flush) BEFORE committing offsets,
so a bad event is never dropped.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import Producer


def build_dlq_record(
    *,
    original_topic: str,
    partition: int,
    offset: int,
    error: str,
    raw_value: bytes | None,
) -> dict[str, Any]:
    """Build the JSON-serializable DLQ record (pure; unit-tested)."""
    if raw_value is None:
        payload = None
    else:
        payload = raw_value.decode("utf-8", errors="replace")
    return {
        "error": error,
        "original_topic": original_topic,
        "partition": partition,
        "offset": offset,
        "payload": payload,
        "dead_lettered_at": datetime.now(UTC).isoformat(),
    }


class DeadLetterQueue:
    def __init__(self, producer_config: dict[str, object], topic: str) -> None:
        self._producer = Producer(producer_config)
        self._topic = topic
        self._errors: list[str] = []

    def _on_delivery(self, err: object, _msg: object) -> None:
        if err is not None:
            self._errors.append(str(err))

    def send(
        self,
        *,
        original_topic: str,
        partition: int,
        offset: int,
        key: bytes | None,
        raw_value: bytes | None,
        error: str,
    ) -> None:
        record = build_dlq_record(
            original_topic=original_topic,
            partition=partition,
            offset=offset,
            error=error,
            raw_value=raw_value,
        )
        # Preserve the original key so replay keeps the same partition routing.
        self._producer.produce(
            self._topic,
            key=key,
            value=json.dumps(record).encode("utf-8"),
            on_delivery=self._on_delivery,
        )

    def flush(self, timeout: float = 30.0) -> None:
        """Block until all queued DLQ messages are acknowledged.

        Raises RuntimeError if anything failed to deliver, so the consumer does
        not commit over an unconfirmed dead-letter.
        """
        remaining = self._producer.flush(timeout)
        if remaining > 0:
            raise RuntimeError(f"DLQ flush timed out with {remaining} message(s) pending")
        if self._errors:
            errs = "; ".join(self._errors)
            self._errors.clear()
            raise RuntimeError(f"DLQ delivery failed: {errs}")
