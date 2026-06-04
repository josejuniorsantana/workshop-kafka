from confluent_kafka.admin import AdminClient, NewTopic

from utils.kafka_client import BOOTSTRAP_SERVERS


TOPICS = [
    "order.created",
    "payment.approved",
    "payment.failed",
    "stock.reserved",
    "stock.failed",
    "order.confirmed",
    "order.cancelled",
]


def main() -> None:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    existing_topics = admin.list_topics(timeout=10).topics

    topics_to_create = [
        NewTopic(topic, num_partitions=1, replication_factor=1)
        for topic in TOPICS
        if topic not in existing_topics
    ]

    if not topics_to_create:
        print("All workshop topics already exist.")
        return

    futures = admin.create_topics(topics_to_create)

    for topic, future in futures.items():
        try:
            future.result()
            print(f"Created topic: {topic}")
        except Exception as exc:
            print(f"Could not create topic {topic}: {exc}")


if __name__ == "__main__":
    main()
