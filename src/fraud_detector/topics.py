"""Create the topics. Safe to run more than once."""

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from . import config

PARTITIONS = 6


def create_topics() -> None:
    admin = AdminClient({"bootstrap.servers": config.BOOTSTRAP})
    wanted = [
        NewTopic(config.TRANSACTIONS, PARTITIONS, 3),
        # One state partition per transaction partition: whoever owns transactions-N restores state-N.
        # Compaction keeps only the newest state per account.
        NewTopic(config.STATE, PARTITIONS, 3, config={"cleanup.policy": "compact"}),
        NewTopic(config.ALERTS, 3, 3),
        # Bad records are kept 30 days so there is time to fix a bug and replay them.
        NewTopic(config.DEAD_LETTERS, 1, 3, config={"retention.ms": str(30 * 24 * 3600 * 1000)}),
    ]
    for name, future in admin.create_topics(wanted).items():
        try:
            future.result()
            print(f"created {name}")
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
            print(f"exists  {name}")
