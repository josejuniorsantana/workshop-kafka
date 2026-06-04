from datetime import datetime, timezone
from random import randint
from uuid import uuid4

from utils.kafka_client import create_producer, publish_event


TOPIC = "order.created"


def build_order_event() -> dict:
    order_number = randint(1000, 9999)
    return {
        "order_id": f"ORD-{order_number}-{uuid4().hex[:6]}",
        "customer_id": f"CUST-{randint(1, 20):03d}",
        "amount": round(randint(50, 5000) / 10, 2),
        "status": "CREATED",
        "created_at": datetime.now(timezone.utc).isoformat(),
    }


def main() -> None:
    producer = create_producer()
    event = build_order_event()

    publish_event(producer, TOPIC, event["order_id"], event)

    print("[ORDER CREATED]")
    print(f"topic={TOPIC}")
    print(f"key={event['order_id']}")
    print(f"payload={event}")


if __name__ == "__main__":
    main()
