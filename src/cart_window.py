import threading
import time
import tkinter as tk
from datetime import datetime, timezone
from random import randint, sample
from tkinter import messagebox, ttk
from uuid import uuid4

from utils.kafka_client import create_producer, publish_event


TOPIC = "order.created"

PRODUCTS = [
    {"name": "Teclado mecanico", "price": 249.90},
    {"name": "Mouse sem fio", "price": 129.90},
    {"name": "Headset", "price": 199.90},
    {"name": "Monitor 24", "price": 899.90},
    {"name": "Cabo USB-C", "price": 39.90},
]


class CartWindow:
    def __init__(self, root: tk.Tk) -> None:
        self.root = root
        self.root.title("Kafka Workshop - Carrinho de Compras")
        self.root.geometry("760x520")
        self.root.minsize(720, 480)

        self.producer = create_producer()
        self.cart: list[dict] = []
        self.customer_id = "CUST-WORKSHOP"

        self.product_var = tk.StringVar(value=PRODUCTS[0]["name"])
        self.status_var = tk.StringVar(value="Pronto para simular compras.")
        self.total_var = tk.StringVar(value="Total: R$ 0,00")
        self.automated_orders_var = tk.IntVar(value=3)
        self.automated_delay_var = tk.DoubleVar(value=1.5)
        self.automation_running = False

        self.build_layout()

    def build_layout(self) -> None:
        main = ttk.Frame(self.root, padding=16)
        main.pack(fill="both", expand=True)

        title = ttk.Label(main, text="Carrinho de Compras", font=("Segoe UI", 18, "bold"))
        title.pack(anchor="w")

        subtitle = ttk.Label(
            main,
            text="Adicione itens e finalize para publicar um evento order.created no Kafka.",
        )
        subtitle.pack(anchor="w", pady=(2, 16))

        content = ttk.Frame(main)
        content.pack(fill="both", expand=True)
        content.columnconfigure(0, weight=1)
        content.columnconfigure(1, weight=2)
        content.rowconfigure(0, weight=1)

        catalog = ttk.LabelFrame(content, text="Produtos", padding=12)
        catalog.grid(row=0, column=0, sticky="nsew", padx=(0, 12))

        for product in PRODUCTS:
            text = f"{product['name']} - R$ {product['price']:.2f}".replace(".", ",")
            ttk.Radiobutton(
                catalog,
                text=text,
                value=product["name"],
                variable=self.product_var,
            ).pack(anchor="w", pady=4)

        ttk.Button(catalog, text="Adicionar item", command=self.add_selected_product).pack(
            fill="x", pady=(16, 4)
        )
        ttk.Button(catalog, text="Limpar carrinho", command=self.clear_cart).pack(fill="x")

        cart_frame = ttk.LabelFrame(content, text="Carrinho", padding=12)
        cart_frame.grid(row=0, column=1, sticky="nsew")
        cart_frame.rowconfigure(0, weight=1)
        cart_frame.columnconfigure(0, weight=1)

        self.cart_tree = ttk.Treeview(
            cart_frame,
            columns=("product", "price"),
            show="headings",
            selectmode="browse",
        )
        self.cart_tree.heading("product", text="Item")
        self.cart_tree.heading("price", text="Valor")
        self.cart_tree.column("product", width=280)
        self.cart_tree.column("price", width=120, anchor="e")
        self.cart_tree.grid(row=0, column=0, sticky="nsew")

        scrollbar = ttk.Scrollbar(cart_frame, orient="vertical", command=self.cart_tree.yview)
        scrollbar.grid(row=0, column=1, sticky="ns")
        self.cart_tree.configure(yscrollcommand=scrollbar.set)

        footer = ttk.Frame(cart_frame)
        footer.grid(row=1, column=0, columnspan=2, sticky="ew", pady=(12, 0))
        footer.columnconfigure(0, weight=1)

        ttk.Label(footer, textvariable=self.total_var, font=("Segoe UI", 12, "bold")).grid(
            row=0, column=0, sticky="w"
        )
        ttk.Button(footer, text="Finalizar pedido", command=self.checkout).grid(
            row=0, column=1, padx=(8, 0)
        )

        automation = ttk.LabelFrame(main, text="Automacao para o workshop", padding=12)
        automation.pack(fill="x", pady=(12, 0))
        automation.columnconfigure(5, weight=1)

        ttk.Label(automation, text="Pedidos").grid(row=0, column=0, sticky="w")
        ttk.Spinbox(
            automation,
            from_=1,
            to=50,
            width=6,
            textvariable=self.automated_orders_var,
        ).grid(row=0, column=1, padx=(6, 16), sticky="w")

        ttk.Label(automation, text="Pausa entre pedidos").grid(row=0, column=2, sticky="w")
        ttk.Spinbox(
            automation,
            from_=0.5,
            to=10.0,
            increment=0.5,
            width=6,
            textvariable=self.automated_delay_var,
        ).grid(row=0, column=3, padx=(6, 16), sticky="w")

        self.automation_button = ttk.Button(
            automation,
            text="Executar roteiro",
            command=self.run_automated_demo,
        )
        self.automation_button.grid(row=0, column=4, sticky="w")

        ttk.Label(main, textvariable=self.status_var).pack(anchor="w", pady=(10, 0))

    def add_selected_product(self) -> None:
        product = next(item for item in PRODUCTS if item["name"] == self.product_var.get())
        self.cart.append(product)
        self.refresh_cart()
        self.status_var.set(f"Item adicionado ao carrinho: {product['name']}")

    def clear_cart(self, update_status: bool = True) -> None:
        self.cart.clear()
        self.refresh_cart()
        if update_status:
            self.status_var.set("Carrinho limpo.")

    def refresh_cart(self) -> None:
        for item in self.cart_tree.get_children():
            self.cart_tree.delete(item)

        for product in self.cart:
            price = f"R$ {product['price']:.2f}".replace(".", ",")
            self.cart_tree.insert("", "end", values=(product["name"], price))

        total = sum(product["price"] for product in self.cart)
        self.total_var.set(f"Total: R$ {total:.2f}".replace(".", ","))

    def checkout(self) -> None:
        if not self.cart:
            messagebox.showinfo("Carrinho vazio", "Adicione pelo menos um item antes de finalizar.")
            return

        order_id = f"ORD-{uuid4().hex[:8].upper()}"
        amount = round(sum(product["price"] for product in self.cart), 2)
        event = {
            "order_id": order_id,
            "customer_id": self.customer_id,
            "amount": amount,
            "status": "CREATED",
            "created_at": datetime.now(timezone.utc).isoformat(),
            "items": [
                {"name": product["name"], "price": product["price"]} for product in self.cart
            ],
        }

        publish_event(self.producer, TOPIC, order_id, event)

        self.status_var.set(f"[ORDER CREATED] Pedido {order_id} publicado no Kafka.")
        self.clear_cart(update_status=False)

    def run_automated_demo(self) -> None:
        if self.automation_running:
            return

        self.automation_running = True
        self.automation_button.configure(state="disabled")
        thread = threading.Thread(target=self._automated_demo, daemon=True)
        thread.start()

    def _automated_demo(self) -> None:
        total_orders = max(1, self.automated_orders_var.get())
        delay_between_orders = max(0.5, self.automated_delay_var.get())

        try:
            for order_index in range(1, total_orders + 1):
                products = sample(PRODUCTS, randint(2, min(4, len(PRODUCTS))))

                self.root.after(0, self.clear_cart, False)
                self.root.after(
                    0,
                    self.status_var.set,
                    f"Automacao iniciando pedido {order_index}/{total_orders}.",
                )

                for item_index, product in enumerate(products, start=1):
                    time.sleep(0.6)
                    self.root.after(0, self.product_var.set, product["name"])
                    self.root.after(0, self.add_selected_product)
                    self.root.after(
                        0,
                        self.status_var.set,
                        f"Pedido {order_index}/{total_orders}: item {item_index} adicionado.",
                    )

                time.sleep(0.7)
                self.root.after(0, self.checkout)
                time.sleep(delay_between_orders)
        finally:
            self.root.after(0, self._finish_automation)

    def _finish_automation(self) -> None:
        self.automation_running = False
        self.automation_button.configure(state="normal")
        self.status_var.set("Roteiro automatizado concluido.")


def main() -> None:
    root = tk.Tk()
    CartWindow(root)
    root.mainloop()


if __name__ == "__main__":
    main()
