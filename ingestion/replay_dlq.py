"""Replay dead-lettered events back onto their original topic.

Each DLQ record keeps the original topic, the original key (as the DLQ message
key), and the original payload. Replay republishes payload -> original_topic with
that same key, so partition routing (and therefore per-key ordering) is preserved.

Safety: replaying an OLD event cannot corrupt newer state. Downstream ordering is
by source LSN, not arrival time, so dbt keeps the highest-LSN version regardless
of when a replayed event lands. A replay that still fails validation simply
returns to the DLQ.

Usage:
    python -m ingestion.replay_dlq [--topic cdc.public.orders] [--limit N] [--dry-run]
"""

from __future__ import annotations

import argparse
import json
import sys
import uuid

from confluent_kafka import Consumer, Producer

from ingestion.config import Config


def _drain_dlq(consumer: Consumer, idle_timeout: float) -> list[object]:
    """Read all currently-available DLQ messages (until idle)."""
    messages: list[object] = []
    while True:
        msg = consumer.poll(idle_timeout)
        if msg is None:
            break
        if msg.error():
            continue
        messages.append(msg)
    return messages


def replay(args: argparse.Namespace) -> int:
    config = Config()
    # A throwaway group so we always read the DLQ from the beginning without
    # disturbing any real consumer's committed offsets.
    consumer = Consumer(
        {
            "bootstrap.servers": config.bootstrap_servers,
            "group.id": f"dlq-replay-{uuid.uuid4()}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([config.dlq_topic])
    producer = Producer(config.producer_config())

    try:
        messages = _drain_dlq(consumer, idle_timeout=args.idle_timeout)
    finally:
        consumer.close()

    replayed = 0
    skipped = 0
    for msg in messages:
        if args.limit is not None and replayed >= args.limit:
            break
        try:
            record = json.loads(msg.value())
        except (ValueError, TypeError):
            skipped += 1
            continue

        original_topic = record.get("original_topic")
        payload = record.get("payload")
        if not original_topic or payload is None:
            skipped += 1
            continue
        if args.topic and original_topic != args.topic:
            skipped += 1
            continue

        if args.dry_run:
            print(f"[dry-run] would replay -> {original_topic} key={msg.key()!r}")
            replayed += 1
            continue

        producer.produce(
            original_topic,
            key=msg.key(),
            value=payload.encode("utf-8"),
        )
        replayed += 1

    if not args.dry_run:
        producer.flush(30)

    print(f"replayed={replayed} skipped={skipped} total_dlq={len(messages)}")
    return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Replay DLQ events to their original topic")
    p.add_argument("--topic", default=None, help="only replay events whose original topic matches")
    p.add_argument("--limit", type=int, default=None, help="replay at most N events")
    p.add_argument("--idle-timeout", type=float, default=3.0, help="seconds to wait for DLQ reads")
    p.add_argument("--dry-run", action="store_true", help="show what would be replayed")
    return p.parse_args(argv)


def main() -> None:
    sys.exit(replay(parse_args()))


if __name__ == "__main__":
    main()
