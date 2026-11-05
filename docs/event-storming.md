# Event Storming — ShopFlow

Resultado da sessão de Event Storming (Fase 1). Nomes de eventos/comandos em inglês = nomes no código e nos schemas Avro.

Legenda das cores (convenção Brandolini): 🟧 evento · 🟦 comando · 🟨 agregado · 🟪 política · 🟩 read model · 🟥 hot spot resolvido · 🩷 sistema externo

## Atores e sistemas externos

| Tipo | Item |
|---|---|
| Ator | Seller, Customer, Admin/Ops, Scheduler |
| Externo | Payment Gateway (simulado, falha configurável), SMTP (MailHog). Sem transportadora: envio/entrega via endpoint admin |

## Big picture — fluxo do pedido

```mermaid
flowchart LR
    classDef evt fill:#ffb347,stroke:#c77700,color:#000
    classDef cmd fill:#7ec8ff,stroke:#1f6fb2,color:#000
    classDef agg fill:#fff176,stroke:#b8a400,color:#000
    classDef pol fill:#d7a8ff,stroke:#7b3fb5,color:#000
    classDef ext fill:#ffb6d9,stroke:#c2185b,color:#000

    C1[PlaceOrder]:::cmd --> A1[Order]:::agg --> E1(OrderCreated):::evt
    E1 --> P5{{P5 reservar estoque}}:::pol --> C2[ReserveStock]:::cmd --> A2[StockItem]:::agg
    A2 --> E2(StockReserved):::evt
    A2 --> E2f(StockReservationFailed):::evt
    E2 --> P6{{P6}}:::pol --> C3[MarkReserved]:::cmd --> A1b[Order]:::agg --> E3(OrderReserved):::evt
    E3 --> P7{{P7 cobrar}}:::pol --> C4[ProcessPayment]:::cmd --> A3[Payment]:::agg
    A3 <--> GW[Payment Gateway]:::ext
    A3 --> E4(PaymentCompleted):::evt
    A3 --> E4f(PaymentFailed):::evt
    E4 --> P8{{P8}}:::pol --> C5[MarkPaid]:::cmd --> A1c[Order]:::agg --> E5(OrderPaid):::evt
    E5 --> P9{{P9}}:::pol --> C6[CommitReservation]:::cmd --> A2b[StockItem]:::agg --> E6(StockCommitted):::evt
    E5 --> C7[Ship / Deliver]:::cmd --> A1d[Order]:::agg --> E7(OrderShipped → OrderDelivered):::evt

    E2f & E4f --> P10{{P10 compensar}}:::pol
    EX(StockReservationExpired):::evt --> P10
    P10 --> C8[CancelOrder]:::cmd --> A1e[Order]:::agg --> E8(OrderCancelled):::evt
    E8 --> P11{{P11}}:::pol --> C9[ReleaseReservation]:::cmd --> A2c[StockItem]:::agg --> E9(StockReservationReleased):::evt
    E8 --> P8b{{P8 pagamento tardio / cancelamento pós-PAID}}:::pol --> C10[Refund]:::cmd --> A3b[Payment]:::agg --> E10(PaymentRefunded):::evt
```

## Linhas do tempo

**Preparação**
```
SellerRegistered → CategoryCreated → ProductCreated → StockReplenished → PriceChanged → (ProductDiscontinued)
ItemAddedToCart → CartItemQuantityChanged → CartRepriced → ItemRemovedFromCart → (checkout síncrono)
```

**Pedido — caminho feliz**
```
OrderCreated → StockReserved → OrderReserved → PaymentCompleted → OrderPaid → StockCommitted → OrderShipped → OrderDelivered
```

**Compensações**
```
OrderCreated   → StockReservationFailed          → OrderCancelled(OUT_OF_STOCK)
OrderReserved  → PaymentFailed                   → OrderCancelled(PAYMENT_FAILED)       → StockReservationReleased
StockReserved  → 15 min sem pagamento → StockReservationExpired → OrderCancelled(RESERVATION_EXPIRED)
OrderCancelled → PaymentCompleted (atrasado)     → RefundRequested                      → PaymentRefunded
OrderPaid      → CancelOrder (cliente)           → OrderCancelled(CUSTOMER) → RefundRequested + StockReturned
OrderPaid      → reserva já EXPIRED no inventory → re-reserva com saldo: StockCommitted | sem saldo: StockCommitFailed → OrderCancelled(STOCK_UNAVAILABLE) + RefundRequested
```
Após `StockCommitted`, a liberação é uma devolução ao físico (`StockReturned`), não liberação de reserva. Diagramas de sequência em [saga.md](saga.md).

## Comandos → Agregado → Eventos

| Contexto | Ator | Comando | Agregado | Evento(s) | Invariantes |
|---|---|---|---|---|---|
| Catalog | Seller | `RegisterSeller` | Seller | SellerRegistered | e-mail único |
| Catalog | Seller | `CreateCategory` | Category | CategoryCreated | nome único |
| Catalog | Seller | `CreateProduct` | Product | ProductCreated | preço > 0, categoria existe, SKU único por seller |
| Catalog | Seller | `ChangePrice` | Product | PriceChanged | preço > 0, produto ativo |
| Catalog | Seller | `DiscontinueProduct` | Product | ProductDiscontinued | — |
| Inventory | Seller | `ReplenishStock` | StockItem | StockReplenished | qtd > 0 |
| Inventory | Policy | `ReserveStock` | StockItem | StockReserved / StockReservationFailed | disponível = físico − reservado ≥ pedido; tudo-ou-nada por pedido |
| Inventory | Policy | `ReleaseReservation` | StockItem | StockReservationReleased / StockReturned | idempotente |
| Inventory | Scheduler | `ExpireReservations` | StockItem | StockReservationExpired | now > reservedAt + 15 min (Clock injetável) |
| Inventory | Policy | `CommitReservation` | StockItem | StockCommitted | reserva ativa; baixa o físico |
| Cart | Customer | `AddItem` / `ChangeQty` / `RemoveItem` | Cart | ItemAddedToCart / CartItemQuantityChanged / ItemRemovedFromCart | qtd > 0, produto ativo (consulta catalog) |
| Cart | Policy | `RepriceCart` | Cart | CartRepriced (interno, não publicado) | — |
| Cart | Customer | `Checkout` | Cart | — (chama order síncrono; limpa em OrderCreated) | carrinho não vazio |
| Order | Cart (sync) | `PlaceOrder` | Order | OrderCreated | snapshot de itens/preços, total > 0 |
| Order | Policy | `MarkReserved` | Order | OrderReserved | estado CREATED |
| Order | Policy | `MarkPaid` | Order | OrderPaid / RefundRequested | RESERVED → PAID; se CANCELLED → refund |
| Order | Policy/Customer | `CancelOrder` | Order | OrderCancelled (+ RefundRequested se PAID) | proibido após SHIPPED |
| Order | Seller/Admin | `Ship` / `Deliver` | Order | OrderShipped / OrderDelivered | PAID → SHIPPED → DELIVERED |
| Payment | Policy | `ProcessPayment` | Payment | PaymentCompleted / PaymentFailed | 1 pagamento por orderId |
| Payment | Policy | `Refund` | Payment | PaymentRefunded | só se COMPLETED |
| Ops | Admin | `ReprocessDeadLetter` | — (técnico) | — | por serviço, por id |

## Políticas

| # | Quando | Então | Serviço |
|---|---|---|---|
| P1 | ProductCreated / PriceChanged / ProductDiscontinued | indexar documento | search |
| P2 | PriceChanged / ProductDiscontinued | `RepriceCart` nos carrinhos com o SKU | cart |
| P3 | ProductCreated | criar StockItem com qtd 0 | inventory |
| P4 | OrderCreated | limpar carrinho do cliente | cart |
| P5 | OrderCreated | `ReserveStock` | inventory |
| P6 | StockReserved | `MarkReserved` | order |
| P7 | OrderReserved | `ProcessPayment` | payment |
| P8 | PaymentCompleted | `MarkPaid`; se pedido CANCELLED → RefundRequested | order |
| P9 | OrderPaid | `CommitReservation` (se a reserva expirou: re-reserva ou `StockCommitFailed`) | inventory |
| P10 | StockReservationFailed / PaymentFailed / StockReservationExpired / StockCommitFailed | `CancelOrder(reason)` | order |
| P11 | OrderCancelled | `ReleaseReservation` (ou StockReturned se já commitado) | inventory |
| P12 | RefundRequested | `Refund` | payment |
| P13 | OrderCreated, OrderPaid, OrderCancelled, OrderShipped, PaymentRefunded | enviar e-mail | notification |
| P14 | qualquer evento de Order/Payment do pedido | atualizar projeção "histórico do cliente" | order (leitura, Mongo) |
| P15 | consumo falhou após retries | publicar em `<topic>.DLT` | todos os consumidores |
| P16 | pedido em RESERVED há > 20 min | consultar `GET /payments/{orderId}` e reconciliar | order (job) |

## Read models

| Read model | Store | Alimentado por |
|---|---|---|
| Busca de produtos | Elasticsearch | P1 |
| Histórico do cliente | MongoDB | P14 |
| Carrinho com preço atual | Redis | P2 |
| Disponibilidade por SKU | Postgres inventory (GET síncrono) | — |
| Mensagens em DLT | tabela `dead_letter` por serviço | P15 |

## Máquina de estados do pedido

```mermaid
stateDiagram-v2
    [*] --> CREATED: PlaceOrder
    CREATED --> RESERVED: StockReserved
    CREATED --> CANCELLED: StockReservationFailed / CancelOrder
    RESERVED --> PAID: PaymentCompleted
    RESERVED --> CANCELLED: PaymentFailed / ReservationExpired / CancelOrder
    PAID --> SHIPPED: Ship
    PAID --> CANCELLED: CancelOrder (+ RefundRequested)
    SHIPPED --> DELIVERED: Deliver
    DELIVERED --> [*]
    CANCELLED --> [*]
```

Evento que chega para transição inválida (ex.: `StockReserved` em pedido CANCELLED) não é erro: é registrado, gera compensação quando aplicável (P11/P8) e a mensagem é marcada como processada.

## Hot spots resolvidos

| # | Questão | Decisão |
|---|---|---|
| 1 | Pedido multi-vendedor | Pedido único; item carrega `sellerId`. Split = limitação conhecida |
| 2 | Momento da reserva | No checkout, primeiro passo da saga; TTL 15 min protege saga travada |
| 3 | Pagamento após expiração | order emite `RefundRequested`; payment estorna |
| 4 | Gatilho do pagamento | `OrderReserved` (order é dono do estado e do valor) |
| 5 | Checkout → pedido | Síncrono cart → order; cart limpa em `OrderCreated`; cart não publica eventos |
| 6 | Chamadas síncronas | order→inventory `GET /availability` (pré-checagem, degrada aceitando o pedido); order→payment `GET /payments/{orderId}` (reconciliação/agregação); cart→catalog preço atual |
| 7 | Cancelar após PAID | Permitido até SHIPPED, com refund |
| 8 | Envio/entrega | Endpoints admin no order-service |
| 9 | Autenticação | Nenhuma; gateway injeta `X-Customer-Id`/`X-Seller-Id`. Limitação conhecida |
| 10 | Notification | Generic subdomain; só tabela de idempotência |
| 11 | Pagamento chega depois da reserva expirar (pedido já PAID) | Inventory tenta re-reservar e baixar; sem saldo, `StockCommitFailed` e o order cancela e estorna (decidido na Fase 5) |
