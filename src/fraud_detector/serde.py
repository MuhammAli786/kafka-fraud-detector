"""Turn dictionaries into Avro bytes and back, using the Schema Registry."""

from importlib.resources import files

from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from . import config


def _schema(name: str) -> str:
    return files("fraud_detector").joinpath(f"schemas/{name}.avsc").read_text()


def _registry() -> SchemaRegistryClient:
    return SchemaRegistryClient({"url": config.SCHEMA_REGISTRY_URL})


def encoder(name: str, topic: str):
    serializer = AvroSerializer(_registry(), _schema(name))
    context = SerializationContext(topic, MessageField.VALUE)
    return lambda record: serializer(record, context)


def decoder(name: str, topic: str):
    deserializer = AvroDeserializer(_registry(), _schema(name))
    context = SerializationContext(topic, MessageField.VALUE)
    return lambda data: deserializer(data, context)
