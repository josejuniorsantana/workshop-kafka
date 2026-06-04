import argparse
import json
import queue
import threading
import time
import tkinter as tk
from datetime import datetime
from tkinter import ttk
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, KafkaError

from utils.kafka_client import BOOTSTRAP_SERVERS, json_deserializer


TOPICS = [
    "order.created",
    "payment.approved",
    "payment.failed",
    "stock.reserved",
    "stock.failed",
    "order.confirmed",
    "order.cancelled",
]

TOPIC_LABELS = {
    "order.created": "[ORDER CREATED]",
    "payment.approved": "[PAYMENT APPROVED]",
    "payment.failed": "[PAYMENT FAILED]",
    "stock.reserved": "[STOCK RESERVED]",
    "stock.failed": "[STOCK FAILED]",
    "order.confirmed": "[ORDER CONFIRMED]",
    "order.cancelled": "[COMPENSATION TRIGGERED] -> [ORDER CANCELLED]",
}

TOPIC_COLORS = {
    "order.created": "#E8F1FF",
    "payment.approved": "#E8F8EF",
    "payment.failed": "#FDECEC",
    "stock.reserved": "#ECF8F3",
    "stock.failed": "#FFF3E0",
    "order.confirmed": "#E7F6E7",
    "order.cancelled": "#FFE8E8",
}


class KafkaMonitorWindow:
    def __init__(self, root: tk.Tk, from_beginning: bool) -> None:
        self.root = root
        self.root.title("Kafka Workshop - Monitor de Eventos")
        self.root.geometry("980x620")
        self.root.minsize(900, 540)

        self.from_beginning = from_beginning
        self.messages: queue.Queue[dict] = queue.Queue()
        self.stop_event = threading.Event()
        self.consumer: Consumer | None = None
        self.event_count = 0
        self.topic_counts = {topic: 0 for topic in TOPICS}

        self.status_var = tk.StringVar(value="Conectando ao Kafka...")
        self.count_var = tk.StringVar(value="Eventos exibidos: 0")
        self.topic_count_vars = {
            topic: tk.StringVar(value=f"{TOPIC_LABELS[topic]}: 0") for topic in TOPICS
        }

        self.build_layout()
        self.start_consumer()
        self.root.after(200, self.process_messages)
        self.root.protocol("WM_DELETE_WINDOW", self.close)

    def build_layout(self) -> None:
        main = ttk.Frame(self.root, padding=16)
        main.pack(fill="both", expand=True)
        main.rowconfigure(3, weight=1)
        main.columnconfigure(0, weight=1)

        title = ttk.Label(main, text="Monitor Kafka e Backend", font=("Segoe UI", 18, "bold"))
        title.grid(row=0, column=0, sticky="w")

        subtitle = ttk.Label(
            main,
            text="Acompanhe os eventos publicados nos topicos da Saga em tempo real.",
        )
        subtitle.grid(row=1, column=0, sticky="w", pady=(2, 12))

        counters = ttk.LabelFrame(main, text="Contadores por topico", padding=8)
        counters.grid(row=2, column=0, columnspan=2, sticky="ew", pady=(0, 12))

        for index, topic in enumerate(TOPICS):
            label = ttk.Label(counters, textvariable=self.topic_count_vars[topic])
            label.grid(row=index // 4, column=index % 4, sticky="w", padx=(0, 18), pady=2)

        self.tree = ttk.Treeview(
            main,
            columns=("time", "topic", "partition", "offset", "key", "status"),
            show="headings",
            selectmode="browse",
        )
        self.tree.heading("time", text="Hora")
        self.tree.heading("topic", text="Topico")
        self.tree.heading("partition", text="Partition")
        self.tree.heading("offset", text="Offset")
        self.tree.heading("key", text="Key")
        self.tree.heading("status", text="Evento")

        self.tree.column("time", width=90, anchor="center")
        self.tree.column("topic", width=150)
        self.tree.column("partition", width=80, anchor="center")
        self.tree.column("offset", width=80, anchor="center")
        self.tree.column("key", width=180)
        self.tree.column("status", width=180)

        for topic, color in TOPIC_COLORS.items():
            self.tree.tag_configure(topic, background=color)

        self.tree.grid(row=3, column=0, sticky="nsew")
        self.tree.bind("<<TreeviewSelect>>", self.show_selected_payload)

        scrollbar = ttk.Scrollbar(main, orient="vertical", command=self.tree.yview)
        scrollbar.grid(row=3, column=1, sticky="ns")
        self.tree.configure(yscrollcommand=scrollbar.set)

        details = ttk.LabelFrame(main, text="Payload selecionado", padding=8)
        details.grid(row=4, column=0, columnspan=2, sticky="ew", pady=(12, 0))
        details.columnconfigure(0, weight=1)

        self.payload_text = tk.Text(details, height=8, wrap="word")
        self.payload_text.grid(row=0, column=0, sticky="ew")

        footer = ttk.Frame(main)
        footer.grid(row=5, column=0, columnspan=2, sticky="ew", pady=(12, 0))
        footer.columnconfigure(1, weight=1)

        ttk.Button(footer, text="Limpar tela", command=self.clear_screen).grid(row=0, column=0)
        ttk.Label(footer, textvariable=self.status_var).grid(row=0, column=1, sticky="w", padx=12)
        ttk.Label(footer, textvariable=self.count_var).grid(row=0, column=2, sticky="e")

    def start_consumer(self) -> None:
        thread = threading.Thread(target=self.consume_loop, daemon=True)
        thread.start()

    def consume_loop(self) -> None:
        group_id = f"workshop-monitor-{uuid4().hex[:8]}"
        offset_policy = "earliest" if self.from_beginning else "latest"
        self.consumer = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP_SERVERS,
                "group.id": group_id,
                "auto.offset.reset": offset_policy,
                "enable.auto.commit": True,
            }
        )
        self.consumer.subscribe(TOPICS)
        self.messages.put(
            {
                "kind": "status",
                "text": f"Monitorando {len(TOPICS)} topicos com auto.offset.reset={offset_policy}.",
            }
        )

        try:
            while not self.stop_event.is_set():
                message = self.consumer.poll(0.5)

                if message is None:
                    continue
                if message.error():
                    if message.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                        self.messages.put(
                            {
                                "kind": "status",
                                "text": (
                                    "Aguardando criacao dos topicos Kafka. "
                                    "Execute src/setup_topics.py se abriu o monitor manualmente."
                                ),
                            }
                        )
                        continue

                    raise KafkaException(message.error())

                payload = json_deserializer(message.value())
                self.messages.put(
                    {
                        "kind": "event",
                        "time": datetime.now().strftime("%H:%M:%S"),
                        "topic": message.topic(),
                        "partition": message.partition(),
                        "offset": message.offset(),
                        "key": message.key().decode("utf-8") if message.key() else "",
                        "payload": payload,
                    }
                )
        except Exception as exc:
            self.messages.put({"kind": "status", "text": f"Erro no consumer: {exc}"})
        finally:
            if self.consumer is not None:
                self.consumer.close()

    def process_messages(self) -> None:
        while not self.messages.empty():
            item = self.messages.get()

            if item["kind"] == "status":
                self.status_var.set(item["text"])
                continue

            self.add_event(item)

        if not self.stop_event.is_set():
            self.root.after(200, self.process_messages)

    def add_event(self, item: dict) -> None:
        topic = item["topic"]
        payload = item["payload"] or {}
        label = TOPIC_LABELS.get(topic, topic)
        key = item["key"]

        row_id = self.tree.insert(
            "",
            "end",
            values=(
                item["time"],
                topic,
                item["partition"],
                item["offset"],
                key,
                label,
            ),
        )
        self.tree.set(row_id, "status", label)
        self.tree.item(row_id, tags=(topic,))
        self.tree.see(row_id)
        self.tree.selection_set(row_id)
        self.tree.focus(row_id)
        self.tree_payloads[row_id] = payload

        self.event_count += 1
        self.topic_counts[topic] += 1
        self.count_var.set(f"Eventos exibidos: {self.event_count}")
        self.topic_count_vars[topic].set(f"{TOPIC_LABELS[topic]}: {self.topic_counts[topic]}")

    @property
    def tree_payloads(self) -> dict:
        if not hasattr(self, "_tree_payloads"):
            self._tree_payloads = {}
        return self._tree_payloads

    def show_selected_payload(self, _event: object) -> None:
        selection = self.tree.selection()
        if not selection:
            return

        row_id = selection[0]
        payload = self.tree_payloads.get(row_id, {})
        self.payload_text.delete("1.0", "end")
        self.payload_text.insert("1.0", json.dumps(payload, indent=2, ensure_ascii=False))

    def clear_screen(self) -> None:
        for item in self.tree.get_children():
            self.tree.delete(item)
        self.tree_payloads.clear()
        self.payload_text.delete("1.0", "end")
        self.event_count = 0
        self.topic_counts = {topic: 0 for topic in TOPICS}
        self.count_var.set("Eventos exibidos: 0")
        for topic in TOPICS:
            self.topic_count_vars[topic].set(f"{TOPIC_LABELS[topic]}: 0")

    def close(self) -> None:
        self.stop_event.set()
        self.status_var.set("Encerrando monitor...")
        time.sleep(0.2)
        self.root.destroy()


def main() -> None:
    parser = argparse.ArgumentParser(description="Janela para acompanhar eventos Kafka da demo.")
    parser.add_argument(
        "--latest",
        action="store_true",
        help="Mostra apenas novos eventos, ignorando eventos antigos dos topicos.",
    )
    args = parser.parse_args()

    root = tk.Tk()
    KafkaMonitorWindow(root, from_beginning=not args.latest)
    root.mainloop()


if __name__ == "__main__":
    main()
