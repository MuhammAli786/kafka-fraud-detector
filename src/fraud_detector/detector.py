"""Read transactions, apply the rules, write alerts. Each input counts exactly once.

One Kafka transaction holds everything a batch produces:
  1. alerts            -> alerts
  2. broken records    -> transactions.dlq
  3. changed state     -> fraud-state (compacted)
  4. the input offsets -> the consumer group
They all commit or none do. After a crash the next detector reloads the state that matches
the committed offsets and carries on from there.
"""

import time

from confluent_kafka import (
    OFFSET_BEGINNING,
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
)
from confluent_kafka.serialization import SerializationError

from . import config
from .rules import AccountState, InvalidTransaction, evaluate, validate
from .serde import decoder, encoder

BATCH_SIZE = 500


class Detector:
    def __init__(self, instance: str):
        self.decode = decoder("transaction", config.TRANSACTIONS)
        self.encode_alert = encoder("alert", config.ALERTS)
        self.state: dict[int, dict[str, AccountState]] = {}  # partition -> account -> state
        self.processed = self.alerts = self.dead = 0

        self.producer = Producer(
            config.producer_config(
                # A restarted instance reuses its ID. Kafka then aborts whatever the dead one left open.
                **{"transactional.id": f"{config.DETECTOR_GROUP}-{instance}", "transaction.timeout.ms": 30_000}
            )
        )
        self.producer.init_transactions()
        self.consumer = Consumer(config.consumer_config(config.DETECTOR_GROUP))
        self.consumer.subscribe(
            [config.TRANSACTIONS], on_assign=self._on_assign, on_revoke=self._on_revoke, on_lost=self._on_revoke
        )

    def _on_assign(self, _consumer, partitions) -> None:
        numbers = [p.partition for p in partitions]
        self.state.update(restore_state(numbers))
        accounts = sum(len(self.state[n]) for n in numbers)
        print(f"assigned partitions {numbers}, restored {accounts} accounts", flush=True)

    def _on_revoke(self, _consumer, partitions) -> None:
        for p in partitions:
            self.state.pop(p.partition, None)

    def run(self, idle_exit: float) -> None:
        """Process until interrupted, or until no message arrives for `idle_exit` seconds (0 = forever)."""
        first = last = None
        idle_since = None
        try:
            while True:
                batch = self.consumer.consume(BATCH_SIZE, timeout=0.5)
                now = time.monotonic()
                if not batch:
                    # Waiting for partitions is not the same as having nothing to do.
                    idle_since = (idle_since or now) if self.state else None
                    if idle_exit and idle_since and now - idle_since >= idle_exit:
                        break
                    continue
                idle_since = None
                first = first or now
                if self._process(batch):
                    last = time.monotonic()
                    print(f"processed={self.processed} alerts={self.alerts} dead={self.dead}", flush=True)
        except KeyboardInterrupt:
            pass
        finally:
            self.consumer.close()
        if last:
            print(f"done: {self.processed} records in {last - first:.1f}s ({self.processed / (last - first):,.0f}/s)")

    def _process(self, batch) -> bool:
        offsets: dict[int, int] = {}
        touched: set[tuple[int, str]] = set()
        alerts = dead = count = 0
        self.producer.begin_transaction()
        try:
            for message in batch:
                if message.error():
                    raise KafkaException(message.error())
                partition = message.partition()
                if partition not in self.state:
                    continue  # taken away by a rebalance, its new owner will process it
                offsets[partition] = message.offset() + 1
                count += 1
                try:
                    txn = self.decode(message.value())
                    if txn is None:
                        raise InvalidTransaction("record has no value")
                    validate(txn)
                except (SerializationError, InvalidTransaction, ValueError, EOFError) as error:
                    self._dead_letter(message, error)
                    dead += 1
                    continue
                account = txn["account_id"]
                state = self.state[partition].setdefault(account, AccountState())
                for alert in evaluate(state, txn):
                    self._send(config.ALERTS, key=account, value=self.encode_alert(alert))
                    alerts += 1
                touched.add((partition, account))

            for partition, account in touched:
                self._send(
                    config.STATE, key=account, value=self.state[partition][account].to_json(), partition=partition
                )
            self.producer.send_offsets_to_transaction(
                [TopicPartition(config.TRANSACTIONS, p, o) for p, o in offsets.items()],
                self.consumer.consumer_group_metadata(),
            )
            self.producer.commit_transaction()
        except KafkaException as error:
            if error.args[0].fatal():
                raise  # for example, another process started with the same instance name
            print(f"transaction aborted, retrying: {error}", flush=True)
            self.producer.abort_transaction()
            self._rewind()
            return False
        self.processed += count
        self.alerts += alerts
        self.dead += dead
        return True

    def _send(self, topic: str, **record) -> None:
        while True:
            try:
                self.producer.produce(topic, **record)
                break
            except BufferError:
                self.producer.poll(0.5)
        self.producer.poll(0)

    def _dead_letter(self, message, error: Exception) -> None:
        """Keep the original bytes, and say in the headers what went wrong and where it came from."""
        kept = [(k, v) for k, v in message.headers() or [] if not k.startswith("dlq.")]
        self._send(
            config.DEAD_LETTERS,
            key=message.key(),
            value=message.value(),
            headers=kept
            + [
                ("dlq.error", f"{type(error).__name__}: {error}".encode()),
                ("dlq.source", f"{message.topic()}/{message.partition()}/{message.offset()}".encode()),
            ],
        )

    def _rewind(self) -> None:
        """Go back to the last committed offsets and the state that belongs to them."""
        owned = [TopicPartition(config.TRANSACTIONS, p) for p in self.state]
        if not owned:
            return
        self.state = restore_state([p.partition for p in owned])
        for p in self.consumer.committed(owned, timeout=10):
            self.consumer.seek(TopicPartition(p.topic, p.partition, p.offset if p.offset >= 0 else OFFSET_BEGINNING))


def restore_state(partitions: list[int]) -> dict[int, dict[str, AccountState]]:
    """Rebuild state by reading the compacted state topic up to its end."""
    state: dict[int, dict[str, AccountState]] = {p: {} for p in partitions}
    if not partitions:
        return state
    # The true end of the log, including any transaction that is still open.
    peek = Consumer(config.consumer_config("unused", **{"isolation.level": "read_uncommitted"}))
    ends = {p: peek.get_watermark_offsets(TopicPartition(config.STATE, p), timeout=10)[1] for p in partitions}
    peek.close()

    reader = Consumer(config.consumer_config("unused", **{"enable.partition.eof": True}))
    reader.assign([TopicPartition(config.STATE, p, OFFSET_BEGINNING) for p in partitions])
    waiting = set(partitions)
    deadline = time.monotonic() + 120
    while waiting:
        if time.monotonic() > deadline:
            raise RuntimeError(f"could not restore state for partitions {sorted(waiting)}")
        message = reader.poll(1.0)
        if message is None:
            continue
        if message.error():
            if message.error().code() != KafkaError._PARTITION_EOF:
                raise KafkaException(message.error())
            # A read_committed reader stops at an open transaction. Only finish at the true end.
            if message.offset() >= ends[message.partition()]:
                waiting.discard(message.partition())
            continue
        state[message.partition()][message.key().decode()] = AccountState.from_json(message.value())
    reader.close()
    return state
