"""Validation of the Debezium envelope, exercised against the real fixtures."""

import json
from pathlib import Path

import pytest

from ingestion.validation import InvalidEvent, parse_event

FIX = Path(__file__).resolve().parent / "fixtures"


def _value_bytes(fixture_name: str) -> bytes:
    rec = json.loads((FIX / fixture_name).read_text())
    return json.dumps(rec["value"]).encode()


def _key_bytes(fixture_name: str) -> bytes:
    rec = json.loads((FIX / fixture_name).read_text())
    return json.dumps(rec["key"]).encode()


def _parse(fixture_name: str):
    return parse_event(
        topic="cdc.public.customers",
        partition=2,
        offset=10,
        key=_key_bytes(fixture_name),
        value=_value_bytes(fixture_name),
    )


def test_parse_read_event():
    rec = _parse("read.json")
    assert rec.operation == "r"
    assert rec.source_table == "customers"
    assert isinstance(rec.source_lsn, int)
    assert rec.before_data is None
    assert rec.after_data is not None


def test_parse_update_has_before_and_after():
    rec = _parse("update.json")
    assert rec.operation == "u"
    assert rec.before_data["status"] != rec.after_data["status"]


def test_parse_delete_has_before_only():
    rec = _parse("delete.json")
    assert rec.operation == "d"
    assert rec.before_data is not None
    assert rec.after_data is None


def test_record_key_preserved():
    rec = _parse("create.json")
    assert json.loads(rec.record_key) == {"customer_id": 32}


def test_decimal_stays_string():
    rec = parse_event(
        topic="cdc.public.orders",
        partition=0,
        offset=0,
        key=_key_bytes("read_order.json"),
        value=_value_bytes("read_order.json"),
    )
    assert isinstance(rec.after_data["total_amount"], str)


def test_tombstone_value_rejected():
    # The consumer filters tombstones; parse_event treats a null value as invalid.
    with pytest.raises(InvalidEvent):
        parse_event(topic="t", partition=0, offset=0, key=b"k", value=None)


def test_malformed_json_rejected():
    with pytest.raises(InvalidEvent):
        parse_event(topic="t", partition=0, offset=0, key=b"k", value=b"{not json")


def test_missing_op_rejected():
    payload = json.dumps({"source": {"table": "orders"}, "after": {"x": 1}}).encode()
    with pytest.raises(InvalidEvent):
        parse_event(topic="t", partition=0, offset=0, key=b"k", value=payload)


def test_unknown_op_rejected():
    payload = json.dumps({"op": "x", "source": {"table": "orders"}, "after": {"x": 1}}).encode()
    with pytest.raises(InvalidEvent):
        parse_event(topic="t", partition=0, offset=0, key=b"k", value=payload)


def test_both_before_and_after_null_rejected():
    payload = json.dumps({"op": "c", "source": {"table": "orders"}}).encode()
    with pytest.raises(InvalidEvent):
        parse_event(topic="t", partition=0, offset=0, key=b"k", value=payload)
