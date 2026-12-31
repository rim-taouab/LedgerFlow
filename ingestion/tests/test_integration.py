"""End-to-end Phase 3 verification against a live Redpanda.

Scenarios (BUILD_STEPS Phase 3 "Verify"):
  1. Crash between landing and commit, restart -> no loss (duplicates allowed).
  2. A malformed payload reaches the DLQ (not landed).
  3. A dead-lettered event can be replayed to its original topic.

Skipped automatically when no broker is reachable, so `make test` still runs
without Docker. Uses throwaway topics (uuid-suffixed) and a fresh consumer group
per test, so it never touches the real cdc.* topics.
"""

from __future__ import annotations

import json
import os
import threading
import time
import uuid

import pytest

pytest.importorskip("confluent_kafka")
from confluent_kafka import Producer  # noqa: E402
from confluent_kafka.admin import AdminClient, NewTopic  # noqa: E402

from ingestion.config import Config  # noqa: E402
from ingestion.consumer import CDCConsumer  # noqa: E402
from ingestion.dlq import DeadLetterQueue  # noqa: E402
from ingestion.loader import FileLoader  # noqa: E402

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def _broker_available() -> bool:
    try:
        AdminClient({"bootstrap.servers": BOOTSTRAP}).list_topics(timeout=3)
        return True
    except Exception:  # noqa: BLE001
        return False


pytestmark = pytest.mark.skipif(not _broker_available(), reason="no Kafka broker reachable")


class _NullMetrics:
    """Stand-in so integration tests don't depend on the ops database."""

    def record_batch(self, **_kw: object) -> None: ...
    def record_lag(self, **_kw: object) -> None: ...
    def record_dlq(self, **_kw: object) -> None: ...
    def record_heartbeat(self, **_kw: object) -> None: ...
    def close(self) -> None: ...


def _admin() -> AdminClient:
    return AdminClient({"bootstrap.servers": BOOTSTRAP})


def _create_topic(name: str, partitions: int = 3) -> None:
    fs = _admin().create_topics([NewTopic(name, num_partitions=partitions, replication_factor=1)])
    for f in fs.values():
        try:
            f.result(timeout=15)
        except Exception:  # noqa: BLE001 (already exists is fine)
            pass


def _delete_topics(*names: str) -> None:
    try:
        _admin().delete_topics(list(names))
    except Exception:  # noqa: BLE001
        pass


def _envelope(order_id: int, lsn: int) -> bytes:
    return json.dumps(
        {
            "op": "c",
            "source": {"table": "orders", "lsn": lsn, "ts_us": 1, "txId": 5},
            "before": None,
            "after": {"order_id": order_id, "total_amount": "10.00", "status": "pending"},
        }
    ).encode()


def _produce(topic: str, messages: list[tuple[bytes, bytes]]) -> None:
    p = Producer({"bootstrap.servers": BOOTSTRAP})
    for key, value in messages:
        p.produce(topic, key=key, value=value)
    p.flush(15)


def _make_consumer(cfg: Config, topics: list[str], *, crash_on_commit: bool = False) -> CDCConsumer:
    consumer = CDCConsumer(
        cfg,
        FileLoader(cfg.landing_dir),
        DeadLetterQueue(cfg.producer_config(), cfg.dlq_topic),
        _NullMetrics(),
        topics=topics,
    )
    if crash_on_commit:

        def _boom(*_a: object, **_k: object) -> None:
            raise RuntimeError("simulated crash between landing and commit")

        consumer._commit = _boom  # type: ignore[method-assign]
    return consumer


def _run_until(consumer: CDCConsumer, predicate, timeout: float = 25.0) -> Exception | None:
    captured: dict[str, Exception] = {}

    def target() -> None:
        try:
            consumer.run()
        except Exception as exc:  # noqa: BLE001
            captured["exc"] = exc

    t = threading.Thread(target=target, daemon=True)
    t.start()
    deadline = time.time() + timeout
    while time.time() < deadline:
        if "exc" in captured or predicate():
            break
        time.sleep(0.2)
    consumer._running = False
    t.join(timeout=15)
    return captured.get("exc")


def _landed_order_ids(landing_dir: str, table: str = "orders") -> set[int]:
    import pathlib

    ids: set[int] = set()
    for f in pathlib.Path(landing_dir, table).glob("*.jsonl"):
        for line in f.read_text().splitlines():
            if line:
                rec = json.loads(line)
                if rec["after_data"]:
                    ids.add(rec["after_data"]["order_id"])
    return ids


def test_crash_between_land_and_commit_no_loss(tmp_path):
    suffix = uuid.uuid4().hex[:8]
    topic = f"itest.{suffix}.orders"
    group = f"itest-{suffix}"
    _create_topic(topic)
    try:
        _produce(
            topic,
            [(json.dumps({"order_id": i}).encode(), _envelope(i, 1000 + i)) for i in range(1, 6)],
        )

        landing = str(tmp_path / "landing")
        base = {
            "group_id": group,
            "landing_dir": landing,
            "dlq_topic": f"itest.dlq_{suffix}",
            "batch_max_seconds": 1.0,
        }

        # 1st consumer crashes right after landing, before commit.
        crasher = _make_consumer(Config(**base), [topic], crash_on_commit=True)
        # Wait for the crash (the runner also breaks when the thread raises).
        exc = _run_until(crasher, lambda: False, timeout=20)
        assert exc is not None, "consumer should have crashed at commit"
        assert _landed_order_ids(landing), "something should have landed before the crash"

        # 2nd consumer, same group: no commit happened, so it re-reads -> no loss.
        healthy = _make_consumer(Config(**base), [topic])
        _run_until(healthy, lambda: _landed_order_ids(landing) >= {1, 2, 3, 4, 5}, timeout=20)
        assert _landed_order_ids(landing) == {1, 2, 3, 4, 5}
    finally:
        _delete_topics(topic, f"itest.dlq_{suffix}")


def test_malformed_goes_to_dlq_and_can_replay(tmp_path, monkeypatch):
    suffix = uuid.uuid4().hex[:8]
    topic = f"itest.{suffix}.orders"
    dlq_topic = f"itest.dlq_{suffix}"
    group = f"itest-{suffix}"
    _create_topic(topic)
    _create_topic(dlq_topic)
    try:
        marker = f"MALFORMED_{suffix}"
        _produce(
            topic,
            [
                (b'{"order_id":1}', _envelope(1, 1001)),
                (b'{"order_id":2}', _envelope(2, 1002)),
                (b'{"order_id":99}', f"{{bad json {marker}".encode()),  # malformed
            ],
        )

        landing = str(tmp_path / "landing")
        cfg = Config(
            group_id=group, landing_dir=landing, dlq_topic=dlq_topic, batch_max_seconds=1.0
        )
        consumer = _make_consumer(cfg, [topic])
        _run_until(consumer, lambda: _landed_order_ids(landing) >= {1, 2}, timeout=20)

        # Valid events landed; malformed did not.
        assert _landed_order_ids(landing) == {1, 2}

        # The malformed event is in the DLQ with the marker and original topic.
        dlq_records = _drain(dlq_topic, group + "-dlqcheck")
        bad = [r for r in dlq_records if marker in (r.get("payload") or "")]
        assert len(bad) == 1
        assert bad[0]["original_topic"] == topic

        # Replay it back onto the original topic (replay reads DLQ_TOPIC from env).
        from ingestion import replay_dlq

        monkeypatch.setenv("DLQ_TOPIC", dlq_topic)
        rc = replay_dlq.replay(replay_dlq.parse_args(["--topic", topic]))
        assert rc == 0

        # The malformed payload reappears on the original topic.
        replayed = _drain_raw(topic, group + "-replaycheck")
        assert any(marker in v for v in replayed)
    finally:
        _delete_topics(topic, dlq_topic)


def _drain(topic: str, group: str) -> list[dict]:
    from confluent_kafka import Consumer

    c = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    c.subscribe([topic])
    out: list[dict] = []
    deadline = time.time() + 8
    while time.time() < deadline:
        msg = c.poll(1.0)
        if msg is None or msg.error():
            if out:
                break
            continue
        try:
            out.append(json.loads(msg.value()))
        except (ValueError, TypeError):
            pass
    c.close()
    return out


def _drain_raw(topic: str, group: str) -> list[str]:
    from confluent_kafka import Consumer

    c = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    c.subscribe([topic])
    out: list[str] = []
    deadline = time.time() + 8
    while time.time() < deadline:
        msg = c.poll(1.0)
        if msg is None or msg.error():
            if out:
                break
            continue
        out.append((msg.value() or b"").decode("utf-8", errors="replace"))
    c.close()
    return out
