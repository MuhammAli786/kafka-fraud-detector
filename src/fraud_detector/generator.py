"""Generate fake transactions, with some fraud and some broken records mixed in."""

import heapq
import random
import time
import uuid
from collections.abc import Iterator
from decimal import Decimal

from confluent_kafka import Producer

from . import config
from .serde import encoder

ACCOUNTS = 5_000
MEAN_GAP_MS = 100  # average simulated time between two normal transactions
FRAUD_RATE = 0.001  # chance that a transaction starts a fraud pattern


def transactions(count: int, seed: int, start_ms: int) -> Iterator[dict]:
    """Yield `count` transactions in event-time order. The same arguments give the same output."""
    rng = random.Random(seed)
    clock = start_ms
    planned: list = []  # future fraud transactions, earliest first
    ticket = 0  # breaks ties in the heap

    def build(account: str, kind: str, dollars: float, when: int) -> dict:
        return {
            "transaction_id": str(uuid.UUID(int=rng.getrandbits(128))),
            "account_id": account,
            "type": kind,
            "amount": Decimal(f"{dollars:.2f}"),
            "currency": "CAD",
            "event_time_ms": when,
        }

    for _ in range(count):
        if planned and planned[0][0] <= clock:
            when, _, account, kind, dollars = heapq.heappop(planned)
            yield build(account, kind, dollars, when)
            continue

        account = f"ACC-{rng.randrange(ACCOUNTS):05d}"
        if rng.random() < FRAUD_RATE:
            if rng.random() < 0.5:  # velocity: a burst of small purchases a few seconds apart
                pattern = [("PURCHASE", rng.uniform(1, 50), rng.randint(2_000, 10_000)) for _ in range(7)]
            else:  # structuring: deposits just under $10,000, minutes apart
                pattern = [
                    ("CASH_DEPOSIT", rng.uniform(8_500, 9_900), rng.randint(600_000, 2_400_000))
                    for _ in range(4)
                ]
            when = clock
            for kind, dollars, gap in pattern:
                when += gap
                ticket += 1
                heapq.heappush(planned, (when, ticket, account, kind, dollars))

        kind = "CASH_DEPOSIT" if rng.random() < 0.1 else "PURCHASE"
        yield build(account, kind, rng.uniform(1, 2_000), clock)
        clock += int(rng.expovariate(1 / MEAN_GAP_MS))


def generate(count: int, seed: int, start_ms: int | None, bad_rate: float, rate: float) -> None:
    """Send transactions to Kafka. `rate` is messages per second, 0 means as fast as possible."""
    producer = Producer(producer_settings())
    encode = encoder("transaction", config.TRANSACTIONS)
    chaos = random.Random(seed + 1)  # separate, so broken records do not change the good ones
    failures = []
    broken = 0

    def on_delivery(error, _message):
        if error:
            failures.append(error)

    def send(key: str, value: bytes) -> None:
        while True:
            try:
                producer.produce(config.TRANSACTIONS, key=key, value=value, on_delivery=on_delivery)
                break
            except BufferError:  # local queue is full, let it drain
                producer.poll(0.5)
        producer.poll(0)

    began = time.monotonic()
    for i, txn in enumerate(transactions(count, seed, start_ms or int(time.time() * 1000))):
        # Same key, same partition: each account's transactions stay in order.
        send(txn["account_id"], encode(txn))
        if chaos.random() < bad_rate:
            broken += 1
            if broken % 2:
                send(txn["account_id"], b"this is not avro")
            else:
                send(txn["account_id"], encode({**txn, "transaction_id": f"bad-{i}", "amount": Decimal("-1.00")}))
        if rate:
            time.sleep(max(0.0, began + (i + 1) / rate - time.monotonic()))
    producer.flush()
    if failures:
        raise RuntimeError(f"{len(failures)} messages failed, first error: {failures[0]}")
    seconds = time.monotonic() - began
    print(f"sent {count} transactions and {broken} broken records in {seconds:.1f}s ({(count + broken) / seconds:,.0f}/s)")


def producer_settings() -> dict:
    return config.producer_config(**{"queue.buffering.max.messages": 200_000})
