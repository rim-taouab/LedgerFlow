"""Static checks on the Debezium connector config (no Docker required).

These lock in the correctness-critical settings from the roadmap so an edit that
breaks CDC semantics fails in CI rather than silently producing wrong data.
"""

import json
from pathlib import Path

CONFIG = json.loads((Path(__file__).resolve().parents[1] / "connector-config.json").read_text())
CFG = CONFIG["config"]


def test_connector_class_and_plugin():
    assert CFG["connector.class"] == "io.debezium.connector.postgresql.PostgresConnector"
    assert CFG["plugin.name"] == "pgoutput"
    assert CFG["topic.prefix"] == "cdc"


def test_decimals_are_strings():
    # Binary decimals cannot be cast in dbt (roadmap #1).
    assert CFG["decimal.handling.mode"] == "string"


def test_tombstones_on_delete_enabled():
    assert CFG["tombstones.on.delete"] == "true"


def test_snapshot_mode_initial():
    assert CFG["snapshot.mode"] == "initial"


def test_json_converters_without_schemas():
    assert CFG["key.converter"].endswith("JsonConverter")
    assert CFG["value.converter"].endswith("JsonConverter")
    assert CFG["key.converter.schemas.enable"] == "false"
    assert CFG["value.converter.schemas.enable"] == "false"


def test_all_six_tables_captured():
    tables = set(CFG["table.include.list"].split(","))
    assert tables == {
        "public.customers",
        "public.products",
        "public.orders",
        "public.order_items",
        "public.payments",
        "public.debezium_heartbeat",
    }


def test_heartbeat_configured():
    assert int(CFG["heartbeat.interval.ms"]) > 0
    assert "debezium_heartbeat" in CFG["heartbeat.action.query"]


def test_publication_autocreate_filtered():
    assert CFG["publication.autocreate.mode"] == "filtered"


def test_password_is_not_committed():
    # The real secret must never live in the repo; only the env placeholder.
    assert CFG["database.password"] == "${DEBEZIUM_PG_PASSWORD}"
