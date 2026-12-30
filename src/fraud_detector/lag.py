"""Terminal dashboard: how far behind each consumer group is, and whether replicas are healthy."""

import time

from confluent_kafka import Consumer, KafkaException, TopicPartition

from . import config


def lag(watch: float) -> None:
    pairs = [(config.DETECTOR_GROUP, config.TRANSACTIONS), (config.SINK_GROUP, config.ALERTS)]
    consumers = [(Consumer(config.consumer_config(group)), group, topic) for group, topic in pairs]
    failures = 0
    try:
        while True:
            lines = [f"{'GROUP':<18}{'TOPIC':<16}{'PART':>4}{'COMMITTED':>12}{'END':>12}{'LAG':>10}"]
            try:
                for consumer, group, topic in consumers:
                    lines += _group_lines(consumer, group, topic)
                lines.append(_replica_line(consumers[0][0]))
            except KafkaException as error:  # normal for a few seconds while a new leader is elected
                failures += 1
                if failures == 15:
                    raise
                print(f"waiting for the cluster: {error.args[0].str()}", flush=True)
                time.sleep(2)
                continue
            failures = 0
            print(("\033[2J\033[H" if watch else "") + "\n".join(lines), flush=True)
            if not watch:
                break
            time.sleep(watch)
    except KeyboardInterrupt:
        pass
    finally:
        for consumer, _, _ in consumers:
            consumer.close()


def _group_lines(consumer, group: str, topic: str) -> list[str]:
    numbers = sorted(consumer.list_topics(topic, timeout=10).topics[topic].partitions)
    lines, total = [], 0
    for p in consumer.committed([TopicPartition(topic, n) for n in numbers], timeout=10):
        low, end = consumer.get_watermark_offsets(TopicPartition(topic, p.partition), timeout=10)
        done = max(p.offset, low)  # a group that never committed starts at the beginning
        total += end - done
        lines.append(f"{group:<18}{topic:<16}{p.partition:>4}{done:>12,}{end:>12,}{end - done:>10,}")
    lines.append(f"{'':<18}{'total':<16}{'':>28}{total:>10,}")
    return lines


def _replica_line(consumer) -> str:
    metadata = consumer.list_topics(timeout=10)
    behind = [
        f"{topic.topic}-{p.id}"
        for topic in metadata.topics.values()
        for p in topic.partitions.values()
        if len(p.isrs) < len(p.replicas)
    ]
    return f"brokers up: {len(metadata.brokers)}   under-replicated partitions: {len(behind)}"
