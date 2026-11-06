#!/usr/bin/env python3
"""
Prova o trace distribuído de ponta a ponta: um checkout pelo gateway com um traceparent conhecido
precisa aparecer no Jaeger como UM trace, passando por gateway → cart → order → Kafka → inventory →
order → Kafka → payment → … (os saltos Kafka passam pela outbox + Debezium via header traceparent).

Uso (na raiz do repo):  python3 infra/trace_check.py
Imprime a árvore de spans e o link do trace na UI do Jaeger.
"""
import os
import secrets
import sys
import uuid

sys.path.insert(0, os.path.dirname(__file__))
from chaos_test import GATEWAY, ORDER, http, setup, wait_until  # noqa: E402

JAEGER = "http://localhost:26686"
EXPECTED = {"api-gateway", "cart-service", "order-service", "inventory-service", "payment-service", "notification-service"}


# Um caminho raiz → folha precisa passar por estes spans, nesta ordem (os saltos Kafka são a prova
# de que o traceparent atravessou outbox → Debezium → header → listener).
CHAIN = [
    ("api-gateway", "http post"),
    ("cart-service", "http post /cart/checkout"),
    ("order-service", "http post /orders"),
    ("inventory-service", "order.order receive"),      # OrderCreated → reserva
    ("order-service", "inventory.stock receive"),      # StockReserved → OrderReserved
    ("payment-service", "order.order receive"),        # OrderReserved → cobrança
    ("order-service", "payment.payment receive"),      # PaymentCompleted → OrderPaid
    ("inventory-service", "order.order receive"),      # OrderPaid → baixa do estoque
]


def has_chain(data):
    spans = [s for t in data for s in t["spans"]]
    procs = {k: v["serviceName"] for t in data for k, v in t["processes"].items()}
    parent = {s["spanID"]: next((r["spanID"] for r in s.get("references", []) if r["refType"] == "CHILD_OF"), None) for s in spans}
    by_id = {s["spanID"]: s for s in spans}
    for leaf in spans:
        path, sid = [], leaf["spanID"]
        while sid in by_id:
            path.append((procs[by_id[sid]["processID"]], by_id[sid]["operationName"]))
            sid = parent[sid]
        it = iter(reversed(path))
        if all(step in it for step in CHAIN):  # subsequência em ordem
            return True
    return False


def trace(trace_id):
    _, body = http("GET", f"{JAEGER}/api/traces/{trace_id}")
    return (body or {}).get("data") or []


def main():
    products = setup()
    customer = str(uuid.uuid4())
    h = {"X-Customer-Id": customer}
    http("PUT", f"{GATEWAY}/api/cart/items/{products['ok']}", {"quantity": 1}, h)

    trace_id = secrets.token_hex(16)
    status, order = http("POST", f"{GATEWAY}/api/cart/checkout", None,
                         {**h, "Idempotency-Key": f"trace-{trace_id}", "traceparent": f"00-{trace_id}-{secrets.token_hex(8)}-01"})
    assert status == 201, f"checkout respondeu {status}"
    oid = order["id"]
    wait_until("pedido PAID", lambda: (http("GET", f"{ORDER}/admin/orders/{oid}")[1] or {}).get("status") == "PAID", timeout=60)

    ok = wait_until("a cadeia completa da saga no Jaeger", lambda: has_chain(trace(trace_id)), timeout=90)

    data = trace(trace_id)
    spans = [s for t in data for s in t["spans"]]
    procs = {k: v["serviceName"] for t in data for k, v in t["processes"].items()}
    by_id = {s["spanID"]: s for s in spans}
    children = {}
    for s in spans:
        parent = next((r["spanID"] for r in s.get("references", []) if r["refType"] == "CHILD_OF"), None)
        children.setdefault(parent if parent in by_id else None, []).append(s)

    def show(span, depth):
        print(f"{'  ' * depth}{procs[span['processID']]:<22} {span['operationName']:<45} {span['duration'] / 1000:8.1f} ms")
        for c in sorted(children.get(span["spanID"], []), key=lambda c: c["startTime"]):
            show(c, depth + 1)

    print(f"\nTrace {trace_id}: {len(spans)} spans, {len(set(procs.values()))} serviços")
    for root in sorted(children.get(None, []), key=lambda s: s["startTime"]):
        show(root, 0)
    print(f"\n{JAEGER}/trace/{trace_id}")
    missing = EXPECTED - set(procs.values())
    if not ok or missing:
        print(f"\nTRACE INCOMPLETO: serviços ausentes {sorted(missing)}; cadeia completa: {ok}")
        return 1
    print("\nTRACE OK: um único trace do gateway ao payment")
    return 0


if __name__ == "__main__":
    sys.exit(main())
