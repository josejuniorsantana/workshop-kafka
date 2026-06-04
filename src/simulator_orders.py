import argparse
import time
from datetime import datetime, timezone
from random import randint
from uuid import uuid4

from utils.kafka_client import create_producer, publish_event


TOPIC = "order.created"


def build_order_event(customer_id: str | None = None, amount: float | None = None) -> dict:
    order_number = randint(1000, 9999)
    return {
        "order_id": f"ORD-{order_number}-{uuid4().hex[:6]}",
        "customer_id": customer_id or f"CUST-{randint(1, 20):03d}",
        "amount": amount if amount is not None else round(randint(50, 5000) / 10, 2),
        "status": "CREATED",
        "created_at": datetime.now(timezone.utc).isoformat(),
    }


def send_orders(total: int, interval: float) -> None:
    producer = create_producer()

    for current in range(1, total + 1):
        event = build_order_event()
        publish_event(producer, TOPIC, event["order_id"], event)

        print(f"[ORDER CREATED] {current}/{total}")
        print(f"topic={TOPIC} key={event['order_id']} payload={event}")

        if current < total and interval > 0:
            time.sleep(interval)


def ask_int(prompt: str, default: int) -> int:
    value = input(f"{prompt} [{default}]: ").strip()
    return default if value == "" else int(value)


def ask_float(prompt: str, default: float) -> float:
    value = input(f"{prompt} [{default}]: ").strip()
    return default if value == "" else float(value)


def interactive_menu() -> None:
    print("Kafka Workshop - Simulador de pedidos")
    print("Este simulador publica eventos no topico order.created.")

    while True:
        print()
        print("1 - Enviar 1 pedido")
        print("2 - Enviar varios pedidos")
        print("0 - Sair")

        option = input("Escolha uma opcao: ").strip()

        if option == "1":
            send_orders(total=1, interval=0)
        elif option == "2":
            total = ask_int("Quantidade de pedidos", 10)
            interval = ask_float("Intervalo entre pedidos em segundos", 0.5)
            send_orders(total=total, interval=interval)
        elif option == "0":
            print("Simulador encerrado.")
            break
        else:
            print("Opcao invalida.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Simula chamadas publicando varios pedidos no Kafka.")
    parser.add_argument("--orders", type=int, help="Quantidade de pedidos para publicar.")
    parser.add_argument("--interval", type=float, default=0.5, help="Intervalo entre pedidos em segundos.")
    args = parser.parse_args()

    if args.orders:
        send_orders(total=args.orders, interval=args.interval)
    else:
        interactive_menu()


if __name__ == "__main__":
    main()
