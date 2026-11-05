# inventory-service

Bounded context **Inventory** (core): estoque por produto e reservas temporárias de pedidos. Publica no tópico `inventory.stock` (chave = `orderId`) via outbox + Debezium. Consome `catalog.product` para criar o item de estoque de cada produto novo (política P3).

## Modelo

- **StockItem**: `onHand` é o físico e `reserved` é o que está preso em reservas ativas. O disponível é a diferença entre os dois. Um `CHECK` no banco garante `0 ≤ reserved ≤ onHand`.
- **Reservation**: uma por pedido (`orderId` é a chave), tudo ou nada, com TTL configurável (`inventory.reservations.ttl`, padrão 15 min).

```
ACTIVE ──release──▶ RELEASED      (StockReservationReleased)
  │ ├───expire───▶ EXPIRED       (StockReservationExpired)
  │ └───commit───▶ COMMITTED ──release──▶ RETURNED   (StockCommitted → StockReturned)
REJECTED (StockReservationFailed: OUT_OF_STOCK | UNKNOWN_PRODUCT)
```

Toda operação é idempotente:
- reservar de novo o mesmo pedido devolve a reserva existente, sem evento novo;
- liberar, baixar ou expirar uma reserva em estado terminal não faz nada.

## Concorrência

- A reserva trava os `StockItem` com `SELECT … FOR UPDATE`, sempre em ordem de `productId`, para evitar deadlock.
- Liberação, baixa e expiração travam primeiro a reserva e depois os itens, na mesma ordem. Nenhum caminho trava na ordem inversa.
- O job de expiração usa `FOR UPDATE SKIP LOCKED` em lotes de 100, então várias instâncias dividem o trabalho sem se bloquear.
- O relógio é um `java.time.Clock` injetado, o que permite aos testes controlar o tempo.

## API (porta 8102)

| Método | Caminho | Descrição |
|---|---|---|
| GET | `/stock/{productId}` | `{onHand, reserved, available}` |
| POST | `/stock/{productId}/replenish` | `{quantity}` + `X-Seller-Id` (só o dono do produto) |
| GET | `/availability?productIds=a,b` | Pré-checagem síncrona do order-service (1 a 100 ids). Produto desconhecido fica de fora da resposta e deve ser tratado como indisponível. |
| GET | `/reservations/{orderId}` | Status, linhas e `expiresAt` |
| GET/POST | `/admin/dlt/...` | Inspeção e replay de DLT (`libs/kafka-support`) |

Os comandos de reserva, baixa e liberação ainda não são disparados por eventos. Na Fase 5 eles passam a reagir a `OrderCreated`, `OrderPaid` e `OrderCancelled`.

## Idempotência de consumo

`ProductCreated` é registrado em `processed_message` (por `eventId`) na mesma transação do efeito. Uma reentrega vira no-op.

## Testes

```bash
./gradlew :services:inventory-service:test
```

- `ReservationTest`: tudo ou nada, motivo da recusa, expiração exatamente no TTL, baixa seguida de devolução, e reserva expirada que não aceita mais baixa nem liberação.
- `InventoryIT` (Testcontainers: Postgres, Kafka, Schema Registry e Debezium com `infra/debezium/inventory-outbox.json`):
  - evento duplicado aplicado uma única vez;
  - só o dono repõe estoque;
  - tudo ou nada com idempotência por pedido;
  - **10 reservas concorrentes para 3 unidades resultam em exatamente 3 aceitas**;
  - **expiração com relógio controlado**: nada acontece em 14:59, a reserva expira em 15:00, e pagamento ou cancelamento posteriores não mexem no estoque;
  - baixa e devolução;
  - endpoint de disponibilidade;
  - os eventos publicados conferem com o esperado.
