import json
from typing import Any

from confluent_kafka import Consumer, Producer


BOOTSTRAP_SERVERS = "localhost:9092"


def create_producer() -> Producer:
    """Create a Kafka producer configured for the local workshop broker."""
    return Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})


def create_consumer(group_id: str, topics: list[str]) -> Consumer:
    """Create a Kafka consumer that starts from the beginning for replay demos."""
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )
    consumer.subscribe(topics)
    return consumer


def json_serializer(payload: dict[str, Any]) -> bytes:
    """Serialize dictionaries to JSON bytes for Kafka."""
    return json.dumps(payload, ensure_ascii=False).encode("utf-8")


def json_deserializer(payload: bytes | None) -> dict[str, Any] | None:
    """Deserialize Kafka JSON bytes back to Python dictionaries."""
    if payload is None:
        return None
    return json.loads(payload.decode("utf-8"))


def publish_event(producer: Producer, topic: str, key: str, payload: dict[str, Any]) -> None:
    """Publish an event and wait for delivery so terminal demos are deterministic."""
    producer.produce(topic=topic, key=key.encode("utf-8"), value=json_serializer(payload))
    producer.flush()
