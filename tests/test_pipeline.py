"""End-to-end tests against the real cluster: `uv run pytest -m integration`."""

import os
import subprocess
import sys
import uuid

import psycopg
import pytest

from fraud_detector.generator import transactions
from fraud_detector.rules import AccountState, evaluate

pytestmark = pytest.mark.integration
START = 1_767_225_600_000  # fixed event time, so the expected alerts never change
COUNT = 60_000
SEED = 7


@pytest.fixture
def env():
    return {**os.environ, "TOPIC_PREFIX": f"test-{uuid.uuid4().hex[:8]}.", "PYTHONUNBUFFERED": "1"}


def fraud(env, *args):
    return [sys.executable, "-m", "fraud_detector.cli", *args]


def run(env, *args) -> str:
    result = subprocess.run(fraud(env, *args), env=env, capture_output=True, text=True, timeout=240)
    assert result.returncode == 0, result.stdout[-2000:] + result.stderr[-2000:]
    return result.stdout


def expected_alerts() -> list[str]:
    """The right answer, worked out with no Kafka and no crashes."""
    states: dict[str, AccountState] = {}
    return [
        alert["alert_id"]
        for txn in transactions(COUNT, SEED, START)
        for alert in evaluate(states.setdefault(txn["account_id"], AccountState()), txn)
    ]


def published(env, topic, name=None) -> list:
    """Every committed record in a topic. Duplicates stay visible."""
    from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition

    from fraud_detector import config
    from fraud_detector.serde import decoder

    decode = decoder(name, topic) if name else (lambda value: value)
    consumer = Consumer(config.consumer_config("test-reader", **{"enable.partition.eof": True}))
    waiting = set(consumer.list_topics(topic, timeout=10).topics[topic].partitions)
    consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in waiting])
    records = []
    while waiting:
        message = consumer.poll(10)
        assert message is not None, "timed out reading back"
        if message.error():
            waiting.discard(message.partition())
        else:
            records.append(decode(message.value()))
    consumer.close()
    return records


def crash_after(env, records: int) -> None:
    """Start a detector and kill it with SIGKILL once it has processed some records."""
    process = subprocess.Popen(fraud(env, "detect"), env=env, stdout=subprocess.PIPE, text=True)
    for line in process.stdout:
        if line.startswith("processed=") and int(line.split()[0].split("=")[1]) >= records:
            break
    else:
        pytest.fail("detector exited before it could be killed")
    process.kill()
    process.wait()


def test_two_crashes_lose_and_duplicate_nothing(env):
    prefix = env["TOPIC_PREFIX"]
    run(env, "topics")
    run(env, "generate", "--count", str(COUNT), "--seed", str(SEED), "--start-ms", str(START), "--bad-rate", "0.001")
    crash_after(env, 10_000)
    crash_after(env, 10_000)
    run(env, "detect", "--idle-exit", "5")

    expected = expected_alerts()
    alerts = [a["alert_id"] for a in published(env, f"{prefix}alerts", "alert")]
    assert len(expected) > 20
    assert sorted(alerts) == sorted(expected)

    sent = published(env, f"{prefix}transactions")
    assert len(published(env, f"{prefix}transactions.dlq")) == len(sent) - COUNT > 0

    # The sink is safe to repeat too: both runs together leave one row per alert.
    run(env, "sink", "--idle-exit", "3")
    with psycopg.connect("postgresql://fraud:fraud@localhost:55432/fraud") as db:
        rows = db.execute("SELECT count(*) FROM alerts WHERE alert_id = ANY(%s::uuid[])", (expected,)).fetchone()[0]
    assert rows == len(expected)


def test_replayed_dead_letters_are_processed(env):
    """Good records stuck in the dead-letter topic, as if a buggy detector had rejected them."""
    from decimal import Decimal

    from confluent_kafka import Producer

    from fraud_detector import config
    from fraud_detector.serde import encoder

    prefix = env["TOPIC_PREFIX"]
    run(env, "topics")
    encode = encoder("transaction", f"{prefix}transactions")
    producer = Producer(config.producer_config())
    for i in range(5):
        value = encode({"transaction_id": f"{prefix}{i}", "account_id": "ACC-1", "type": "PURCHASE",
                        "amount": Decimal("5.00"), "currency": "CAD", "event_time_ms": START + i * 1000})
        producer.produce(f"{prefix}transactions.dlq", key="ACC-1", value=value)
    producer.produce(f"{prefix}transactions.dlq", key="ACC-1", value=b"still broken")
    producer.flush()

    assert "replayed 6" in run(env, "replay")
    run(env, "detect", "--idle-exit", "3")
    assert [a["rule"] for a in published(env, f"{prefix}alerts", "alert")] == ["VELOCITY"]
    assert published(env, f"{prefix}transactions.dlq").count(b"still broken") == 2
