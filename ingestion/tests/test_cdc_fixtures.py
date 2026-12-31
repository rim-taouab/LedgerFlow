"""Checks on the real captured CDC events (saved as fixtures in Phase 2).

They pin the envelope shape the Phase 3 consumer will rely on: operation codes,
string-encoded decimals, a present source LSN, and a full `before` image on
update/delete (from REPLICA IDENTITY FULL). Tombstones carry a null value.
"""

import json
from pathlib import Path

FIX = Path(__file__).resolve().parent / "fixtures"


def _load(name: str) -> dict:
    return json.loads((FIX / name).read_text())


def test_all_five_event_types_present():
    for name in ("read", "create", "update", "delete", "tombstone"):
        assert (FIX / f"{name}.json").is_file(), f"missing fixture {name}.json"


def test_operation_codes():
    assert _load("read.json")["value"]["op"] == "r"
    assert _load("create.json")["value"]["op"] == "c"
    assert _load("update.json")["value"]["op"] == "u"
    assert _load("delete.json")["value"]["op"] == "d"


def test_tombstone_has_null_value_with_key():
    tomb = _load("tombstone.json")
    assert tomb["value"] is None
    assert tomb["key"]  # the key still identifies the deleted row


def test_decimals_are_strings():
    order = _load("read_order.json")["value"]["after"]
    assert isinstance(order["total_amount"], str)


def test_source_lsn_present_on_every_event():
    for name in ("read", "create", "update", "delete", "read_order"):
        value = _load(f"{name}.json")["value"]
        assert isinstance(value["source"]["lsn"], int)


def test_full_before_image_on_update_and_delete():
    expected_cols = {"customer_id", "email", "country", "status", "created_at", "updated_at"}
    for name in ("update", "delete"):
        before = _load(f"{name}.json")["value"]["before"]
        assert before is not None, f"{name} must carry a before image"
        assert set(before) == expected_cols, f"{name} before image is not full"


def test_update_before_differs_from_after():
    value = _load("update.json")["value"]
    assert value["before"]["status"] != value["after"]["status"]


def test_delete_has_no_after():
    value = _load("delete.json")["value"]
    assert value["before"] is not None
    assert value["after"] is None
