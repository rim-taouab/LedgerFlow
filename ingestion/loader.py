"""Landing loaders. The consumer depends on the Loader interface only, so the
Snowflake loader (Phase 5) drops in without touching the consumer.

FileLoader writes newline-delimited JSON, one file per (topic, partition, offset
range), using a temp file + fsync + atomic rename so a crash never leaves a
half-written file in the landing area. Offsets are committed only after land()
returns.
"""

from __future__ import annotations

import os
import tempfile
from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path

from ingestion.records import LandingRecord


@dataclass(frozen=True)
class LandingBatch:
    """A contiguous run of records from a single topic-partition."""

    table: str
    topic: str
    partition: int
    first_offset: int
    last_offset: int
    records: list[LandingRecord]


class Loader(ABC):
    @abstractmethod
    def land(self, batch: LandingBatch) -> str | None:
        """Durably persist the batch. Must not return until the data is safe.

        Returns an identifier for what was written (e.g. a file path), or None if
        the batch was empty.
        """


class FileLoader(Loader):
    def __init__(self, landing_dir: str | os.PathLike[str]) -> None:
        self.landing_dir = Path(landing_dir)

    def _file_name(self, batch: LandingBatch) -> str:
        # Zero-padded offsets keep lexical order == numeric order.
        offsets = f"{batch.first_offset:020d}-{batch.last_offset:020d}"
        return f"{batch.topic}__p{batch.partition}__{offsets}.jsonl"

    def land(self, batch: LandingBatch) -> str | None:
        if not batch.records:
            return None

        table_dir = self.landing_dir / batch.table
        table_dir.mkdir(parents=True, exist_ok=True)
        final_path = table_dir / self._file_name(batch)

        payload = "".join(r.to_json_line() + "\n" for r in batch.records)

        # Write to a temp file in the same directory, flush+fsync, then rename.
        fd, tmp_name = tempfile.mkstemp(dir=table_dir, suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(payload)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_name, final_path)
        except BaseException:
            # Clean up the temp file on any failure, including interrupts.
            try:
                os.unlink(tmp_name)
            except FileNotFoundError:
                pass
            raise

        # fsync the directory so the rename itself is durable.
        dir_fd = os.open(table_dir, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)

        return str(final_path)
