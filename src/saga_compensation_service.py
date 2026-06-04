from confluent_kafka import KafkaException

from utils.kafka_client import create_consumer, create_producer, json_deserializer, publish_event


INPUT_TOPICS = ["payment.failed", "stock.failed"]
ORDER_CANCELLED_TOPIC = "order.cancelled"
GROUP_ID = "saga-compensation-service"


def main() -> None:
    consumer = create_consumer(GROUP_ID, INPUT_TOPICS)
    producer = create_producer()

    print(f"Compensation service listening to {INPUT_TOPICS}. Press Ctrl+C to stop.")

    try:
        while True:
            message = consumer.poll(1.0)

            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())

            failure = json_deserializer(message.value())
            order_id = failure["order_id"]
            source_topic = message.topic()
            cancelled_event = {
                "order_id": order_id,
                "customer_id": failure["customer_id"],
                "amount": failure["amount"],
                "status": "ORDER_CANCELLED",
                "reason": f"compensation_after_{source_topic}",
            }

            print("[COMPENSATION TRIGGERED]")
            print(
                "A failure event was received, so this service publishes "
                "order.cancelled as the compensating action."
            )

            publish_event(producer, ORDER_CANCELLED_TOPIC, order_id, cancelled_event)

            print("[ORDER CANCELLED]")
            print(
                f"consumed_topic={source_topic} consumed_offset={message.offset()} "
                f"published_topic={ORDER_CANCELLED_TOPIC} payload={cancelled_event}"
            )
    except KeyboardInterrupt:
        print("Compensation service stopped.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
