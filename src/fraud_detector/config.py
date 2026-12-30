"""Connection settings and topic names. Every value can be overridden by an environment variable."""

import os

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092,localhost:29092,localhost:39092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
POSTGRES_DSN = os.getenv("POSTGRES_DSN", "postgresql://fraud:fraud@localhost:55432/fraud")

# A prefix gives each test run its own topics, groups and transactional IDs.
PREFIX = os.getenv("TOPIC_PREFIX", "")

TRANSACTIONS = f"{PREFIX}transactions"
ALERTS = f"{PREFIX}alerts"
DEAD_LETTERS = f"{PREFIX}transactions.dlq"
STATE = f"{PREFIX}fraud-state"

DETECTOR_GROUP = f"{PREFIX}fraud-detector"
SINK_GROUP = f"{PREFIX}alerts-sink"
REPLAY_GROUP = f"{PREFIX}dlq-replay"


def consumer_config(group: str, **extra) -> dict:
    return {
        "bootstrap.servers": BOOTSTRAP,
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,  # offsets are committed only after the work is safe
        "isolation.level": "read_committed",  # never see output of an aborted transaction
        "session.timeout.ms": 10_000,  # a crashed consumer is replaced after 10 seconds
        **extra,
    }


def producer_config(**extra) -> dict:
    return {
        "bootstrap.servers": BOOTSTRAP,
        "enable.idempotence": True,  # retries cannot create duplicates, implies acks=all
        "linger.ms": 10,
        "compression.type": "lz4",
        **extra,
    }
