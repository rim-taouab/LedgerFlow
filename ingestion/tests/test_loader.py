"""FileLoader: atomic landing, file naming, no temp files left behind."""

import json

from ingestion.loader import FileLoader, LandingBatch
from ingestion.records import LandingRecord


def _record(offset: int) -> LandingRecord:
    return LandingRecord(
        source_table="orders",
        record_key=json.dumps({"order_id": offset}),
        operation="c",
        source_ts=1,
        source_lsn=1000 + offset,
        source_tx_id=7,
        ingested_at="2027-01-01T00:00:00+00:00",
        kafka_topic="cdc.public.orders",
        kafka_partition=0,
        kafka_offset=offset,
        before_data=None,
        after_data={"order_id": offset, "total_amount": "10.00"},
        raw_payload={"op": "c"},
    )


def _batch(offsets: list[int]) -> LandingBatch:
    recs = [_record(o) for o in offsets]
    return LandingBatch(
        table="orders",
        topic="cdc.public.orders",
        partition=0,
        first_offset=min(offsets),
        last_offset=max(offsets),
        records=recs,
    )


def test_land_writes_ndjson_file(tmp_path):
    loader = FileLoader(tmp_path)
    path = loader.land(_batch([5, 6, 7]))
    assert path is not None
    lines = [line for line in open(path, encoding="utf-8").read().splitlines() if line]
    assert len(lines) == 3
    first = json.loads(lines[0])
    assert first["kafka_offset"] == 5
    assert first["source_table"] == "orders"


def test_file_name_encodes_topic_partition_offsets(tmp_path):
    loader = FileLoader(tmp_path)
    path = loader.land(_batch([5, 7]))
    name = path.rsplit("/", 1)[-1]
    assert name.startswith("cdc.public.orders__p0__")
    assert name.endswith(".jsonl")
    assert "00000000000000000005-00000000000000000007" in name


def test_lands_under_table_subdir(tmp_path):
    loader = FileLoader(tmp_path)
    loader.land(_batch([1]))
    assert (tmp_path / "orders").is_dir()


def test_no_temp_files_left(tmp_path):
    loader = FileLoader(tmp_path)
    loader.land(_batch([1, 2]))
    leftovers = list((tmp_path / "orders").glob("*.tmp"))
    assert leftovers == []


def test_empty_batch_returns_none(tmp_path):
    loader = FileLoader(tmp_path)
    batch = LandingBatch("orders", "cdc.public.orders", 0, 0, 0, [])
    assert loader.land(batch) is None
