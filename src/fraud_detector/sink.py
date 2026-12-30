"""Copy alerts from Kafka into Postgres.

Postgres commits first, then Kafka. A crash in between repeats some alerts, and the
primary key ignores the repeats. So every alert ends up in the table once.
"""

import time

import psycopg
from confluent_kafka import Consumer, KafkaException

from . import config
from .serde import decoder

INSERT = """
INSERT INTO alerts (alert_id, rule, account_id, triggered_by, event_time,
                    transaction_count, total_amount, transaction_ids)
VALUES (%(alert_id)s, %(rule)s, %(account_id)s, %(triggered_by)s, to_timestamp(%(event_time_ms)s / 1000.0),
        %(transaction_count)s, %(total_amount)s, %(transaction_ids)s)
ON CONFLICT (alert_id) DO NOTHING
"""


def sink(idle_exit: float) -> None:
    decode = decoder("alert", config.ALERTS)
    consumer = Consumer(config.consumer_config(config.SINK_GROUP))
    consumer.subscribe([config.ALERTS])
    received = inserted = 0
    idle_since = None
    try:
        with psycopg.connect(config.POSTGRES_DSN) as db:
            while True:
                batch = consumer.consume(500, timeout=0.5)
                now = time.monotonic()
                if not batch:
                    idle_since = (idle_since or now) if consumer.assignment() else None
                    if idle_exit and idle_since and now - idle_since >= idle_exit:
                        break
                    continue
                idle_since = None
                for message in batch:
                    if message.error():
                        raise KafkaException(message.error())
                with db.cursor() as cursor:
                    cursor.executemany(INSERT, [decode(message.value()) for message in batch])
                    inserted += cursor.rowcount
                db.commit()
                consumer.commit(asynchronous=False)
                received += len(batch)
                print(f"received={received} inserted={inserted}", flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
