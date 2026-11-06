# order-service

Bounded context **Order** (core): dono do estado do pedido e da [saga coreografada](../../docs/saga.md). Publica no tópico `order.order` (chave = `orderId`) via outbox + Debezium. Consome `inventory.stock` e `payment.payment`.

Tem dois lados (CQRS, [ADR-0005](../../docs/adr/0005-cqrs-historico-em-mongo.md)):

- **Escrita:** Postgres, agregado `Order`, saga.
- **Leitura:** histórico do cliente no MongoDB, mantido pela projeção `history.OrderHistoryProjection` (grupo de consumo `order-history`, lê `order.order` e `payment.payment`).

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
| GET | `/orders` | cliente (`X-Customer-Id`), via gateway `GET /api/orders` | 200: até 50 pedidos do cliente, mais recentes primeiro, com itens, `paymentStatus` e `timeline` (**read model Mongo, eventualmente consistente**) |
| GET | `/orders/{id}` | cliente (`X-Customer-Id`) | 200; 404 se o pedido não é do cliente |
| POST | `/orders/{id}/cancel` | cliente | 200 (`REFUND_REQUESTED` se já pago), 409 após SHIPPED |
| GET | `/admin/orders/{id}` | ops | 200 |
| POST | `/admin/orders/{id}/ship`, `/deliver` | ops / `demo.sh` (decisão #8) | 200, 409 |
| GET/POST | `/admin/dlt/...` | ops | inspeção e replay de DLT |

`POST /orders` aceita os preços enviados pelo chamador. Por isso ele **não pode ser exposto pelo gateway**: os preços vêm do carrinho, que os obtém do catálogo. `/admin/**` também fica fora do gateway.

## Chamadas síncronas e reconciliação

- **Pré-checagem** (`GET /availability` no inventory): retry com backoff exponencial e jitter, circuit breaker, bulkhead e timeout de 1 s. Se o inventory informa que falta estoque, a resposta é 409 síncrono. Qualquer falha cai no fallback, que aceita o pedido e deixa a reserva assíncrona decidir.
- **Reconciliação** (política P16): um job consulta `GET /payments/{orderId}` para pedidos parados em RESERVED há mais de 2 min. O resultado é aplicado como evento, com `eventId` determinístico, então a aplicação é idempotente. Se o payment estiver fora, o job tenta no próximo ciclo.

Detalhes e provas em [docs/resilience.md](../../docs/resilience.md).

## Testes

```bash
./gradlew :services:order-service:test
```

- `OrderStateMachineTest`: **matriz completa** (6 estados × 9 gatilhos), mais ciclo de estorno, estorno tardio único e validação.
- `OrderSagaIT` (Testcontainers: Postgres, Kafka, Schema Registry, Debezium e Mongo; o inventory é um stub HTTP). Também verifica a projeção: timeline completa, duplicata aplicada uma vez, isolamento por cliente e `OrderCancelled` v2 com `customerId`. Os eventos de inventory e payment são injetados no Kafka. Cenários:
  - caminho feliz até DELIVERED;
  - sem estoque;
  - pagamento recusado;
  - pagamento após expiração resultando em estorno;
  - pago, mas sem estoque na baixa, resultando em cancelamento e estorno;
  - **duplicatas sem efeito duplicado**;
  - cancelamento pelo cliente após pagamento;
  - pré-checagem com inventory fora do ar;
  - `Idempotency-Key`.
- `OrderResilienceIT` (Toxiproxy): inventory lento ou fora do ar, bulkhead estourado e reconciliação com payment fora e depois de volta.
