# order-service

Bounded context **Order** (core): dono do estado do pedido e da [saga coreografada](../../docs/saga.md). Publica no tópico `order.order` (chave = `orderId`) via outbox + Debezium. Consome `inventory.stock` e `payment.payment`.

## Máquina de estados

Tabela explícita de transições em [`OrderStatus`](src/main/java/com/shopflow/order/domain/OrderStatus.java), com as reações no agregado [`Order`](src/main/java/com/shopflow/order/domain/Order.java):

```
CREATED ──StockReserved──▶ RESERVED ──PaymentCompleted──▶ PAID ──ship──▶ SHIPPED ──deliver──▶ DELIVERED
   │                          │                             │
   ├─StockReservationFailed   ├─PaymentFailed               ├─StockCommitFailed (+ RefundRequested)
   └─cancel (cliente)         ├─StockReservationExpired     └─cancel (cliente)  (+ RefundRequested)
                              └─cancel (cliente)
                 todos ──▶ CANCELLED(reason)
CANCELLED + PaymentCompleted atrasado ──▶ RefundRequested
```

- Um evento que não se aplica ao estado atual é no-op, porque a compensação já disparada faz o estado convergir.
- Comando de usuário inválido devolve 409.
- `paymentStatus` (`NONE → CAPTURED → REFUND_REQUESTED → REFUNDED`) registra o estorno.

## API (porta 8104)

| Método | Caminho | Quem chama | Respostas |
|---|---|---|---|
| POST | `/orders` | **interno** (cart-service): `X-Customer-Id`, `Idempotency-Key`, `{items:[{productId,name,quantity,unitPriceCents}]}` | 201, 409 (pré-checagem sem estoque ou chave de outro cliente), 400 |
| GET | `/orders/{id}` | cliente (`X-Customer-Id`) | 200; 404 se o pedido não é do cliente |
| POST | `/orders/{id}/cancel` | cliente | 200 (`REFUND_REQUESTED` se já pago), 409 após SHIPPED |
| GET | `/admin/orders/{id}` | ops | 200 |
| POST | `/admin/orders/{id}/ship`, `/deliver` | ops / `demo.sh` (decisão #8) | 200, 409 |
| GET/POST | `/admin/dlt/...` | ops | inspeção e replay de DLT |

`POST /orders` aceita os preços enviados pelo chamador. Por isso ele **não pode ser exposto pelo gateway**: os preços vêm do carrinho, que os obtém do catálogo. `/admin/**` também fica fora do gateway.

## Pré-checagem de disponibilidade

`GET /availability` no inventory (timeout de 1 s para conexão e 2 s para leitura). Falta de estoque informada pelo inventory resulta em 409 síncrono. Inventory fora do ar faz o pedido ser aceito, e a reserva assíncrona decide (degradação graciosa). Resilience4j entra na Fase 6.

## Testes

```bash
./gradlew :services:order-service:test
```

- `OrderStateMachineTest`: **matriz completa** (6 estados × 9 gatilhos), mais ciclo de estorno, estorno tardio único e validação.
- `OrderSagaIT` (Testcontainers: Postgres, Kafka, Schema Registry e Debezium; o inventory é um stub HTTP). Os eventos de inventory e payment são injetados no Kafka. Cenários:
  - caminho feliz até DELIVERED;
  - sem estoque;
  - pagamento recusado;
  - pagamento após expiração resultando em estorno;
  - pago, mas sem estoque na baixa, resultando em cancelamento e estorno;
  - **duplicatas sem efeito duplicado**;
  - cancelamento pelo cliente após pagamento;
  - pré-checagem com inventory fora do ar;
  - `Idempotency-Key`.
