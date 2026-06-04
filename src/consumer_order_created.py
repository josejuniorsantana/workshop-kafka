from confluent_kafka import KafkaException

from utils.kafka_client import create_consumer, json_deserializer


TOPIC = "order.created"
GROUP_ID = "order-created-console"


def main() -> None:
    consumer = create_consumer(GROUP_ID, [TOPIC])
    print(f"Listening to topic '{TOPIC}' with group.id='{GROUP_ID}'")
    print("Press Ctrl+C to stop.")

    try:
        while True:
            message = consumer.poll(1.0)

            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())

            key = message.key().decode("utf-8") if message.key() else None
            payload = json_deserializer(message.value())

            print("[ORDER CREATED]")
            print(
                f"partition={message.partition()} "
                f"offset={message.offset()} "
                f"key={key} "
                f"payload={payload}"
            )
    except KeyboardInterrupt:
        print("Consumer stopped.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
