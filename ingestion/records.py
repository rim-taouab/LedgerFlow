"""The normalized record that gets written to the landing files.

One landing record per CDC change event. Raw data is append-only: we keep the
full raw payload alongside the extracted fields, and never deduplicate here
(that happens in dbt, ordered by source_lsn).
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from typing import Any

# Debezium operation codes -> readable names (kept as the raw code in the record).
OP_CREATE = "c"
OP_UPDATE = "u"
OP_DELETE = "d"
OP_READ = "r"  # snapshot


@dataclass(frozen=True)
class LandingRecord:
    source_table: str
    record_key: str  # JSON string of the Debezium message key (the PK)
    operation: str  # c | u | d | r
    source_ts: int | None  # source commit time, epoch microseconds (source.ts_us)
    source_lsn: int | None  # ordering key — never ingestion time
    source_tx_id: int | None
    ingested_at: str  # ISO-8601 UTC, set when this record was built
    kafka_topic: str
    kafka_partition: int
    kafka_offset: int
    before_data: dict[str, Any] | None
    after_data: dict[str, Any] | None
    raw_payload: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def to_json_line(self) -> str:
        # Compact, one line; sort keys for stable, diff-friendly output.
        return json.dumps(self.to_dict(), separators=(",", ":"), sort_keys=True)
