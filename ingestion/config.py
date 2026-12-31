"""Consumer configuration, built from environment variables.

Defaults target the local docker-compose stack so the consumer runs with no
.env. The six captured tables map to their Debezium topics (<prefix>.<schema>.<table>).
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field

TOPIC_PREFIX = "cdc"
SCHEMA = "public"

# Business tables we land. debezium_heartbeat is captured but ignored (see
# consumer); it is deliberately absent here.
LANDED_TABLES = ("customers", "products", "orders", "order_items", "payments")
HEARTBEAT_TABLE = "debezium_heartbeat"


def topic_for(table: str) -> str:
    return f"{TOPIC_PREFIX}.{SCHEMA}.{table}"


def table_from_topic(topic: str) -> str:
    """`cdc.public.orders` -> `orders`."""
    return topic.rsplit(".", 1)[-1]


@dataclass(frozen=True)
class Config:
    bootstrap_servers: str = field(
        default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )
    group_id: str = field(
        default_factory=lambda: os.getenv("CONSUMER_GROUP", "ledgerflow-consumer")
    )
    landing_dir: str = field(default_factory=lambda: os.getenv("LANDING_DIR", "data/landing"))
    dlq_topic: str = field(default_factory=lambda: os.getenv("DLQ_TOPIC", "cdc.dlq"))

    # Micro-batch flush triggers: whichever comes first.
    batch_max_records: int = field(
        default_factory=lambda: int(os.getenv("BATCH_MAX_RECORDS", "500"))
    )
    batch_max_seconds: float = field(
        default_factory=lambda: float(os.getenv("BATCH_MAX_SECONDS", "5"))
    )
    poll_timeout: float = field(default_factory=lambda: float(os.getenv("POLL_TIMEOUT", "1.0")))

    # ops database (metrics). Connects to the same Postgres host, db=ops.
    ops_dsn: str = field(default_factory=lambda: _ops_dsn())

    @property
    def all_topics(self) -> list[str]:
        """Every topic the consumer subscribes to, heartbeat included."""
        return [topic_for(t) for t in (*LANDED_TABLES, HEARTBEAT_TABLE)]

    def kafka_config(self) -> dict[str, object]:
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": self.group_id,
            "enable.auto.commit": False,  # we commit only after durable landing
            "auto.offset.reset": "earliest",
            # Cooperative rebalancing: partitions move incrementally.
            "partition.assignment.strategy": "cooperative-sticky",
            "enable.partition.eof": False,
        }

    def producer_config(self) -> dict[str, object]:
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "enable.idempotence": True,
            "acks": "all",
        }


def _ops_dsn() -> str:
    explicit = os.getenv("OPS_DSN")
    if explicit:
        return explicit
    return (
        f"host={os.getenv('POSTGRES_HOST', 'localhost')} "
        f"port={os.getenv('POSTGRES_PORT', '5433')} "
        f"dbname={os.getenv('OPS_DB', 'ops')} "
        f"user={os.getenv('POSTGRES_USER', 'app')} "
        f"password={os.getenv('POSTGRES_PASSWORD', 'change_me_app')}"
    )
