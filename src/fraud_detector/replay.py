"""Send dead letters back to the transactions topic, for example after fixing a decoding bug."""

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from . import config

MAX_REPLAYS = 3


def replay() -> None:
    consumer = Consumer(config.consumer_config(config.REPLAY_GROUP, **{"enable.partition.eof": False}))
    producer = Producer(config.producer_config())
    partition = TopicPartition(config.DEAD_LETTERS, 0)
    low, end = consumer.get_watermark_offsets(partition, timeout=10)
    committed = consumer.committed([partition], timeout=10)[0].offset
    consumer.assign([TopicPartition(config.DEAD_LETTERS, 0, max(low, committed))])

    sent = gave_up = 0
    failures = []
    quiet = 0
    # Stop at today's end. Records that fail again land after it and wait for the next replay.
    while quiet < 5:
        message = consumer.poll(1.0)
        if message is None:
            quiet += 1  # the last offsets can be transaction markers, which are never delivered
            continue
        if message.error():
            raise KafkaException(message.error())
        if message.offset() >= end:
            break
        quiet = 0
        headers = dict(message.headers() or [])
        attempts = int(headers.get("replay.count", b"0"))
        if attempts >= MAX_REPLAYS:
            gave_up += 1
            print(f"giving up on dlq offset {message.offset()}: {headers.get('dlq.error', b'').decode()}")
            continue
        producer.produce(
            config.TRANSACTIONS,
            key=message.key(),
            value=message.value(),
            headers=[("replay.count", str(attempts + 1).encode())],
            on_delivery=lambda error, _message: failures.append(error) if error else None,
        )
        producer.poll(0)
        sent += 1
    producer.flush()
    if failures:
        raise RuntimeError(f"{len(failures)} replays failed, nothing committed: {failures[0]}")
    consumer.commit(offsets=[TopicPartition(config.DEAD_LETTERS, 0, end)], asynchronous=False)
    consumer.close()
    print(f"replayed {sent}, gave up on {gave_up}")
