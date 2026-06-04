from random import random

from confluent_kafka import KafkaException

from utils.kafka_client import create_consumer, create_producer, json_deserializer, publish_event


INPUT_TOPIC = "order.created"
PAYMENT_APPROVED_TOPIC = "payment.approved"
PAYMENT_FAILED_TOPIC = "payment.failed"
GROUP_ID = "saga-payment-service"


def main() -> None:
    consumer = create_consumer(GROUP_ID, [INPUT_TOPIC])
    producer = create_producer()

    print(f"Payment service listening to '{INPUT_TOPIC}'. Press Ctrl+C to stop.")

    try:
        while True:
            message = consumer.poll(1.0)

            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())

            order = json_deserializer(message.value())
            order_id = order["order_id"]

            # Simple and visible rule for demos: most payments are approved.
            approved = random() >= 0.25
            topic = PAYMENT_APPROVED_TOPIC if approved else PAYMENT_FAILED_TOPIC
            event = {
                "order_id": order_id,
                "customer_id": order["customer_id"],
                "amount": order["amount"],
                "status": "PAYMENT_APPROVED" if approved else "PAYMENT_FAILED",
                "reason": None if approved else "card_declined",
            }

            publish_event(producer, topic, order_id, event)

            label = "[PAYMENT APPROVED]" if approved else "[PAYMENT FAILED]"
            print(label)
            print(f"consumed_offset={message.offset()} published_topic={topic} payload={event}")
    except KeyboardInterrupt:
        print("Payment service stopped.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
