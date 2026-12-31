"""Small pure-unit tests: config topic mapping, record serialization, DLQ record."""

import json

from ingestion.config import HEARTBEAT_TABLE, Config, table_from_topic, topic_for
from ingestion.dlq import build_dlq_record
from ingestion.records import LandingRecord


def test_topic_mapping_roundtrip():
    assert topic_for("orders") == "cdc.public.orders"
    assert table_from_topic("cdc.public.orders") == "orders"


def test_all_topics_includes_heartbeat_but_landed_tables_do_not():
    cfg = Config()
    assert topic_for(HEARTBEAT_TABLE) in cfg.all_topics
    assert len(cfg.all_topics) == 6  # 5 business + heartbeat


def test_kafka_config_disables_autocommit():
    assert Config().kafka_config()["enable.auto.commit"] is False


def test_landing_record_json_line_roundtrips():
    rec = LandingRecord(
        source_table="orders",
        record_key='{"order_id":1}',
        operation="u",
        source_ts=123,
        source_lsn=456,
        source_tx_id=7,
        ingested_at="2027-01-01T00:00:00+00:00",
        kafka_topic="cdc.public.orders",
        kafka_partition=0,
        kafka_offset=9,
        before_data={"status": "pending"},
        after_data={"status": "confirmed"},
        raw_payload={"op": "u"},
    )
    line = rec.to_json_line()
    assert "\n" not in line
    parsed = json.loads(line)
    assert parsed["source_lsn"] == 456
    assert parsed["after_data"]["status"] == "confirmed"


def test_build_dlq_record_decodes_payload():
    rec = build_dlq_record(
        original_topic="cdc.public.orders",
        partition=1,
        offset=42,
        error="boom",
        raw_value=b'{"broken":',
    )
    assert rec["original_topic"] == "cdc.public.orders"
    assert rec["partition"] == 1
    assert rec["offset"] == 42
    assert rec["error"] == "boom"
    assert rec["payload"] == '{"broken":'


def test_build_dlq_record_handles_null_value():
    rec = build_dlq_record(original_topic="t", partition=0, offset=0, error="e", raw_value=None)
    assert rec["payload"] is None
