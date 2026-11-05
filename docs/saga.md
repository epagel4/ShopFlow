# Saga do pedido (coreografada)

Não há orquestrador: cada serviço reage aos eventos dos outros ([ADR-0004](adr/0004-coreografia-vs-orquestracao.md)). Todos os eventos saem por outbox + Debezium. A chave de todos eles é o `orderId`, então os eventos de um mesmo pedido chegam em ordem dentro de cada tópico.

## Caminho feliz

```mermaid
sequenceDiagram
    autonumber
    actor C as Cliente
    participant Cart as cart-service
    participant O as order-service
    participant I as inventory-service
    participant P as payment-service
    participant K as Kafka

    C->>Cart: POST /cart/checkout (Idempotency-Key)
    Cart->>O: POST /orders (itens + preços do carrinho)
    O->>I: GET /availability (pré-checagem — falha = segue)
    O-->>Cart: 201 {orderId} (CREATED)
    Cart-->>C: 201
    O-)K: OrderCreated
    K-)Cart: OrderCreated → remove itens do carrinho
    K-)I: OrderCreated
    I->>I: reserva tudo-ou-nada (TTL 15 min)
    I-)K: StockReserved
    K-)O: StockReserved → RESERVED
    O-)K: OrderReserved
    K-)P: OrderReserved
    P->>P: PENDING → gateway (chave charge-orderId) → COMPLETED
    P-)K: PaymentCompleted
    K-)O: PaymentCompleted → PAID
    O-)K: OrderPaid
    K-)I: OrderPaid → baixa (StockCommitted)
    Note over O: admin: ship → SHIPPED → deliver → DELIVERED
```

## Compensação: pagamento recusado

```mermaid
sequenceDiagram
    autonumber
    participant O as order-service
    participant I as inventory-service
    participant P as payment-service
    participant K as Kafka

    O-)K: OrderCreated
    K-)I: reserva
    I-)K: StockReserved
    K-)O: RESERVED
    O-)K: OrderReserved
    K-)P: cobra
    P-)K: PaymentFailed (cartão recusado)
    K-)O: PaymentFailed → CANCELLED(PAYMENT_FAILED)
    O-)K: OrderCancelled
    K-)I: OrderCancelled → libera reserva
    I-)K: StockReservationReleased
```

## Compensações: estoque e tempo

```mermaid
sequenceDiagram
    autonumber
    participant O as order-service
    participant I as inventory-service
    participant P as payment-service
    participant K as Kafka

    rect rgba(127,127,127,0.12)
    Note over O,I: sem estoque
    O-)K: OrderCreated
    K-)I: reserva recusada
    I-)K: StockReservationFailed
    K-)O: CANCELLED(OUT_OF_STOCK)
    end

    rect rgba(127,127,127,0.12)
    Note over O,P: reserva expira antes do pagamento, e o pagamento chega depois
    I-)K: StockReservationExpired (job, 15 min)
    K-)O: RESERVED → CANCELLED(RESERVATION_EXPIRED)
    O-)K: OrderCancelled (no inventory: no-op, já expirada)
    P-)K: PaymentCompleted (atrasado)
    K-)O: pedido CANCELLED + capturado → RefundRequested
    O-)K: RefundRequested
    K-)P: estorna
    P-)K: PaymentRefunded → paymentStatus REFUNDED
    end

    rect rgba(127,127,127,0.12)
    Note over O,I: pago, mas a reserva expirou no caminho
    O-)K: OrderPaid
    K-)I: reserva EXPIRED: tenta reservar e baixar de novo
    alt ainda há saldo
        I-)K: StockCommitted (pedido segue PAID)
    else acabou
        I-)K: StockCommitFailed
        K-)O: PAID → CANCELLED(STOCK_UNAVAILABLE) + RefundRequested
    end
    end
```

## Garantias

| Situação | Por que o pedido não fica inconsistente |
|---|---|
| Mensagem duplicada | `processed_message` (order e inventory) na mesma transação do efeito. No payment, pagamento único por `orderId` + chave de idempotência do gateway. |
| Evento fora de hora (ex.: `StockReserved` para pedido já cancelado) | A máquina de estados trata como no-op. A compensação já disparada converge o estado. |
| Serviço cai entre gravar e publicar | Outbox: o evento é commitado junto com o estado, e o Debezium publica quando voltar. |
| Payment cai entre cobrar e gravar | A reentrega encontra PENDING, cobra de novo com a mesma chave e recebe o mesmo resultado. |
| Gateway fora do ar | Retry com backoff e depois DLT. O pedido fica RESERVED até a reserva expirar e ser cancelado. Um replay do DLT depois disso vira estorno. |
| Inventory fora do ar no checkout | A pré-checagem degrada para aceitar, e a reserva assíncrona decide quando o serviço voltar. |
| Corrida expiração × pagamento | Tratada nos dois sentidos (diagramas acima). |
