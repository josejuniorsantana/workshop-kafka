from random import random

from confluent_kafka import KafkaException

from utils.kafka_client import create_consumer, create_producer, json_deserializer, publish_event


INPUT_TOPIC = "payment.approved"
STOCK_RESERVED_TOPIC = "stock.reserved"
STOCK_FAILED_TOPIC = "stock.failed"
ORDER_CONFIRMED_TOPIC = "order.confirmed"
GROUP_ID = "saga-stock-service"


def main() -> None:
    consumer = create_consumer(GROUP_ID, [INPUT_TOPIC])
    producer = create_producer()

    print(f"Stock service listening to '{INPUT_TOPIC}'. Press Ctrl+C to stop.")

    try:
        while True:
            message = consumer.poll(1.0)

            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())

            payment = json_deserializer(message.value())
            order_id = payment["order_id"]

            # Simple and visible rule for demos: most stock reservations succeed.
            reserved = random() >= 0.25
            stock_topic = STOCK_RESERVED_TOPIC if reserved else STOCK_FAILED_TOPIC
            stock_event = {
                "order_id": order_id,
                "customer_id": payment["customer_id"],
                "amount": payment["amount"],
                "status": "STOCK_RESERVED" if reserved else "STOCK_FAILED",
                "reason": None if reserved else "out_of_stock",
            }

            publish_event(producer, stock_topic, order_id, stock_event)

            if reserved:
                confirmed_event = {
                    "order_id": order_id,
                    "customer_id": payment["customer_id"],
                    "amount": payment["amount"],
                    "status": "ORDER_CONFIRMED",
                }
                publish_event(producer, ORDER_CONFIRMED_TOPIC, order_id, confirmed_event)
                print("[STOCK RESERVED]")
                print(f"consumed_offset={message.offset()} published_topic={stock_topic} payload={stock_event}")
                print("[ORDER CONFIRMED]")
                print(f"published_topic={ORDER_CONFIRMED_TOPIC} payload={confirmed_event}")
            else:
                print("[STOCK FAILED]")
                print(f"consumed_offset={message.offset()} published_topic={stock_topic} payload={stock_event}")
    except KeyboardInterrupt:
        print("Stock service stopped.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
