"""Validate and normalize Debezium CDC events into LandingRecords.

The connector emits JSON without schemas (schemas.enable=false), so the value is
a plain envelope: {before, after, source, op, ts_ms, ...}. Anything that fails to
parse or validate here is raised as InvalidEvent, which the consumer routes to
the DLQ. Tombstones and heartbeats are handled by the consumer before this runs.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, ValidationError, field_validator

from ingestion.records import LandingRecord

VALID_OPS = {"c", "u", "d", "r"}


class InvalidEvent(Exception):
    """Raised when a message cannot be parsed or fails validation."""


class Source(BaseModel):
    model_config = ConfigDict(extra="allow")

    table: str
    lsn: int | None = None
    ts_us: int | None = None
    txId: int | None = None  # noqa: N815 (Debezium field name)

    @field_validator("table")
    @classmethod
    def _table_non_empty(cls, v: str) -> str:
        if not v:
            raise ValueError("source.table is empty")
        return v


class Envelope(BaseModel):
    model_config = ConfigDict(extra="allow")

    op: str
    source: Source
    before: dict[str, Any] | None = None
    after: dict[str, Any] | None = None

    @field_validator("op")
    @classmethod
    def _op_valid(cls, v: str) -> str:
        if v not in VALID_OPS:
            raise ValueError(f"unknown op {v!r}")
        return v


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


def parse_event(
    *,
    topic: str,
    partition: int,
    offset: int,
    key: bytes | None,
    value: bytes | None,
) -> LandingRecord:
    """Parse one Kafka message into a LandingRecord, or raise InvalidEvent.

    The caller must have already filtered tombstones (value is None) and
    heartbeat-topic messages.
    """
    if value is None:
        raise InvalidEvent("message has no value (tombstone should be filtered earlier)")

    try:
        payload = json.loads(value)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise InvalidEvent(f"value is not valid JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise InvalidEvent("value is not a JSON object")

    try:
        env = Envelope.model_validate(payload)
    except ValidationError as exc:
        raise InvalidEvent(f"envelope failed validation: {exc}") from exc

    if env.before is None and env.after is None:
        raise InvalidEvent("both before and after are null")

    record_key = key.decode("utf-8") if key is not None else ""

    return LandingRecord(
        source_table=env.source.table,
        record_key=record_key,
        operation=env.op,
        source_ts=env.source.ts_us,
        source_lsn=env.source.lsn,
        source_tx_id=env.source.txId,
        ingested_at=_utc_now_iso(),
        kafka_topic=topic,
        kafka_partition=partition,
        kafka_offset=offset,
        before_data=env.before,
        after_data=env.after,
        raw_payload=payload,
    )
