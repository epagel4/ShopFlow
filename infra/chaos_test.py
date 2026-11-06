#!/usr/bin/env python3
"""
Chaos test do ShopFlow: derruba um serviço por vez com pedidos em andamento, religa e verifica que
nenhum pedido ficou inconsistente.

Uso (na raiz do repo, com o Docker de pé):  python3 infra/chaos_test.py [vítima ...]
Sem argumentos, derruba em sequência: inventory, payment, order, notification, mongo, debezium e kafka.

Invariantes verificadas ao final:
  1. todo pedido termina em PAID ou CANCELLED (nada preso em CREATED/RESERVED);
  2. PAID         → pagamento COMPLETED e reserva COMMITTED;
     CANCELLED    → pagamento ausente, FAILED ou REFUNDED; reserva liberada/expirada/recusada/devolvida;
                    paymentStatus do pedido NONE ou REFUNDED (estorno concluído, não só pedido);
  3. pedido com preço ...13 cancela por PAYMENT_FAILED; os demais terminam PAID;
  4. estoque de cada produto: onHand = inicial - vendido, reserved = 0;
  5. nenhum DLT com mensagens (nada desviado para tratamento manual);
  6. cada pedido gerou o e-mail "Recebemos seu pedido";
  7. o histórico do cliente (read model no Mongo, via GET /api/orders) converge para o mesmo status do
     pedido e para o status do pagamento no payment-service.
"""
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid

GATEWAY = "http://localhost:8100"
ORDER = "http://localhost:8104"
INVENTORY = "http://localhost:8102"
PAYMENT = "http://localhost:8105"
CONNECT = "http://localhost:8083"
MAILHOG = "http://localhost:8025"
VICTIMS = ["inventory-service", "payment-service", "order-service", "notification-service", "mongo", "debezium", "kafka"]
INITIAL_STOCK = 500
OUTAGE_SECONDS = 15


def http(method, url, body=None, headers=None, timeout=10):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as e:
        return e.code, None
    except (urllib.error.URLError, TimeoutError, ConnectionError):
        return 0, None


def compose(*args):
    subprocess.run(["docker", "compose", *args], check=True, capture_output=True)


def wait_until(what, predicate, timeout=180, interval=2):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    print(f"  timeout esperando: {what}")
    return False


def healthy(service):
    out = subprocess.run(["docker", "compose", "ps", service, "--format", "{{.Health}}"], capture_output=True, text=True).stdout
    return out.strip() in ("healthy", "")  # serviços sem healthcheck (jaeger) não têm Health


def setup():
    print("Subindo ecossistema...")
    services = subprocess.run(["docker", "compose", "config", "--services"], capture_output=True, text=True).stdout.split()
    compose("up", "-d", "--build", "--wait", "--wait-timeout", "600", *[s for s in services if not s.endswith("-init")])
    compose("up", "-d", "kafka-init", "debezium-init")
    wait_until("conectores RUNNING", lambda: all(
        (http("GET", f"{CONNECT}/connectors/{c}/status")[1] or {}).get("connector", {}).get("state") == "RUNNING"
        for c in ("catalog-outbox", "inventory-outbox", "order-outbox", "payment-outbox")), timeout=90)

    tag = str(uuid.uuid4())
    _, created = http("POST", f"{GATEWAY}/api/catalog/sellers", {"name": "Chaos", "email": f"chaos-{tag}@shopflow.dev"})
    seller = created["id"]
    sh = {"X-Seller-Id": seller}
    _, cat = http("POST", f"{GATEWAY}/api/catalog/categories", {"name": f"Chaos {seller[:8]}"})
    products = {}
    for kind, price in (("ok", 1000), ("decline", 1013)):
        _, p = http("POST", f"{GATEWAY}/api/catalog/products",
                    {"sku": f"CHAOS-{kind}-{seller[:8]}", "name": f"Chaos {kind}", "categoryId": cat["id"], "priceCents": price}, sh)
        products[kind] = p["id"]
        wait_until(f"estoque de {kind}", lambda: http("GET", f"{INVENTORY}/stock/{p['id']}")[0] == 200, timeout=60)
        http("POST", f"{GATEWAY}/api/stock/{p['id']}/replenish", {"quantity": INITIAL_STOCK}, sh)
    return products


def checkout(product, quantity):
    """Cria um pedido via gateway. Devolve (orderId|None, quantidade)."""
    customer = str(uuid.uuid4())
    h = {"X-Customer-Id": customer}
    if http("PUT", f"{GATEWAY}/api/cart/items/{product}", {"quantity": quantity}, h)[0] != 200:
        return None
    status, body = http("POST", f"{GATEWAY}/api/cart/checkout", None, {**h, "Idempotency-Key": f"chaos-{customer}"}, timeout=15)
    return (body["id"], customer) if status == 201 else None


def main(victims):
    products = setup()
    orders = []  # (orderId, customer, kind, quantity, vítima)

    def place(kind, qty, victim):
        placed = checkout(products[kind], qty)
        if placed:
            orders.append((placed[0], placed[1], kind, qty, victim))
        return placed is not None

    for victim in victims:
        print(f"\n▶ derrubando {victim}")
        for qty in (1, 2, 1):
            place("ok", qty, victim)
        place("decline", 1, victim)
        compose("stop", "-t", "5", victim)
        accepted = sum(place(kind, 1, victim) for kind in ("ok", "decline"))
        print(f"  {accepted}/2 checkouts aceitos com {victim} fora (degradação)")
        time.sleep(OUTAGE_SECONDS)
        compose("start", victim)
        wait_until(f"{victim} saudável", lambda: healthy(victim), timeout=120)
        print(f"  {victim} de volta")

    print(f"\n{len(orders)} pedidos criados; esperando a saga convergir...")

    def view(order_id):
        return http("GET", f"{ORDER}/admin/orders/{order_id}")[1] or {}

    def settled():
        for oid, *_ in orders:
            v = view(oid)
            if v.get("status") not in ("PAID", "CANCELLED") or v.get("paymentStatus") == "REFUND_REQUESTED":
                return False
        return True

    wait_until("todos os pedidos em estado final", settled, timeout=240, interval=3)

    violations = []
    sold = {kind: 0 for kind in products}
    for oid, customer, kind, qty, victim in orders:
        v = view(oid)
        status, pay_status = v.get("status"), v.get("paymentStatus")
        _, payment = http("GET", f"{PAYMENT}/payments/{oid}")
        _, reservation = http("GET", f"{INVENTORY}/reservations/{oid}")
        p, r = (payment or {}).get("status"), (reservation or {}).get("status")
        problem = None
        if status == "PAID":
            sold[kind] += qty
            if p != "COMPLETED" or r != "COMMITTED":
                problem = f"PAID com pagamento={p} reserva={r}"
            elif kind == "decline":
                problem = "preço ...13 deveria ter sido recusado"
        elif status == "CANCELLED":
            if p not in (None, "FAILED", "REFUNDED") or pay_status not in ("NONE", "REFUNDED"):
                problem = f"CANCELLED com pagamento={p} paymentStatus={pay_status}"
            elif r not in ("RELEASED", "EXPIRED", "REJECTED", "RETURNED"):
                problem = f"CANCELLED com reserva={r}"
            elif kind == "ok":
                problem = f"pedido normal cancelado ({v.get('cancelReason')})"
            elif v.get("cancelReason") != "PAYMENT_FAILED":
                problem = f"motivo {v.get('cancelReason')}"
        else:
            problem = f"preso em {status}"
        if problem:
            violations.append(f"pedido {oid[:8]} (vítima {victim}): {problem}")

    for kind, pid in products.items():
        _, stock = http("GET", f"{INVENTORY}/stock/{pid}")
        expected = INITIAL_STOCK - sold[kind]
        if stock["onHand"] != expected or stock["reserved"] != 0:
            violations.append(f"estoque {kind}: onHand={stock['onHand']} (esperado {expected}) reserved={stock['reserved']}")

    for svc, port, topic in (("order", 8104, "inventory.stock"), ("order", 8104, "payment.payment"),
                             ("order", 8104, "order.order"),  # projeção do histórico
                             ("inventory", 8102, "order.order"), ("payment", 8105, "order.order"),
                             ("notification", 8106, "order.order"), ("cart", 8103, "order.order")):
        _, dead = http("GET", f"http://localhost:{port}/admin/dlt/{topic}.DLT")
        mine = [d for d in (dead or []) if any(d.get("key") == o[0] for o in orders)]
        if mine:
            violations.append(f"{len(mine)} mensagens de {topic} no DLT do {svc}")

    def history(oid, customer):
        _, mine = http("GET", f"{GATEWAY}/api/orders", None, {"X-Customer-Id": customer})
        return next((h for h in (mine or []) if h.get("orderId") == oid), {})

    def projected(oid, customer):
        h = history(oid, customer)
        payment = http("GET", f"{PAYMENT}/payments/{oid}")[1] or {}
        return h.get("status") == view(oid).get("status") and h.get("paymentStatus") == payment.get("status")

    # eventualmente consistente: espera a projeção alcançar a escrita
    wait_until("histórico (Mongo) alcançar a escrita", lambda: all(projected(o[0], o[1]) for o in orders), timeout=120)
    for oid, customer, *_ in orders:
        if not projected(oid, customer):
            h = history(oid, customer)
            violations.append(f"pedido {oid[:8]}: histórico {h.get('status')}/{h.get('paymentStatus')} "
                              f"≠ escrita {view(oid).get('status')}")

    for oid, customer, *_ in orders:
        _, found = http("GET", f"{MAILHOG}/api/v2/search?kind=to&query={customer}@clientes.shopflow.dev")
        if not found or found.get("total", 0) == 0:
            violations.append(f"pedido {oid[:8]}: nenhum e-mail")

    paid = sum(1 for o in orders if view(o[0]).get("status") == "PAID")
    print(f"\n{len(orders)} pedidos: {paid} PAID, {len(orders) - paid} CANCELLED; vendidos {sold}")
    if violations:
        print("\nINCONSISTÊNCIAS:")
        for v in violations:
            print("  ✗", v)
        print("\nCHAOS TEST FALHOU")
        return 1
    print("\nCHAOS TEST OK: nenhum pedido inconsistente")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:] or VICTIMS))
