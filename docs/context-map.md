# Context Map — ShopFlow

```mermaid
flowchart TB
    classDef core fill:#ffd54f,stroke:#b28704,color:#000
    classDef supp fill:#90caf9,stroke:#1565c0,color:#000
    classDef gen fill:#cfd8dc,stroke:#455a64,color:#000
    classDef ext fill:#ffb6d9,stroke:#c2185b,color:#000

    GW[api-gateway<br/><i>infra, não é BC</i>]:::gen
    CAT[Catalog<br/>supporting]:::supp
    SRCH[Search<br/>supporting]:::supp
    CART[Cart<br/>supporting]:::supp
    INV[Inventory<br/>core]:::core
    ORD[Order<br/>core]:::core
    PAY[Payment<br/>core]:::core
    NOT[Notification<br/>generic]:::gen
    PGW[Payment Gateway externo]:::ext
    SMTP[SMTP / MailHog]:::ext

    CAT -- "U → D · PL (Avro) / CF" --> SRCH
    CAT -- "U → D · PL (Avro) / CF" --> INV
    CAT -- "U → D · OHS (REST preço) + PL / CF" --> CART
    ORD -- "U → D · OHS (POST /orders) / C-S" --> CART
    ORD <-- "Partnership · PL (Avro)<br/>sync: Inventory OHS → Order ACL (Pact)" --> INV
    ORD <-- "Partnership · PL (Avro)<br/>sync: Payment OHS → Order ACL (Pact)" --> PAY
    PAY -- "ACL" --> PGW
    ORD -- "PL / CF" --> NOT
    PAY -- "PL / CF" --> NOT
    NOT -- "ACL" --> SMTP
    GW -.-> CAT & CART & ORD & SRCH
```

Siglas: **U/D** upstream/downstream · **PL** Published Language · **OHS** Open Host Service · **CF** Conformist · **ACL** Anticorruption Layer · **C-S** Customer/Supplier.

## Relacionamentos

| Upstream | Downstream | Padrão | Por quê |
|---|---|---|---|
| Catalog | Search | PL + Conformist | Search só projeta; adota o modelo do evento como está |
| Catalog | Inventory | PL + Conformist | Inventory só precisa de `productId`/`sku` para criar StockItem |
| Catalog | Cart | OHS (GET preço) + PL (PriceChanged) + Conformist | Preço no add-item é síncrono; recálculo é por evento |
| Order | Cart | OHS + Customer/Supplier | Cart chama `POST /orders` e consome `OrderCreated` para limpar |
| Order ↔ Inventory | — | Partnership via PL (Avro) | Saga coreografada: os dois publicam e consomem eventos um do outro e evoluem juntos. Na chamada síncrona `GET /availability`, Inventory é OHS e Order usa ACL; o contrato é fixado por Pact (order = consumer) |
| Order ↔ Payment | — | Partnership via PL (Avro) | Idem; `GET /payments/{orderId}` coberto por Pact |
| Payment Gateway (ext.) | Payment | ACL | Isola o domínio do formato do provedor simulado (e de um real futuro) |
| Order, Payment | Notification | PL + Conformist | Notification só reage; não influencia ninguém |

## Published Language — tópicos Kafka

Um tópico por agregado, chave = id do agregado (ordenação garantida por pedido/SKU), vários tipos de evento por tópico (`TopicRecordNameStrategy` no Schema Registry, compatibilidade BACKWARD por subject).

| Tópico | Produtor | Eventos | Consumidores |
|---|---|---|---|
| `catalog.product` | catalog | ProductCreated, PriceChanged, ProductDiscontinued | search, inventory, cart |
| `inventory.stock` | inventory | StockReserved, StockReservationFailed, StockReservationReleased, StockReservationExpired, StockCommitted, StockCommitFailed, StockReturned | order |
| `order.order` | order | OrderCreated, OrderReserved, OrderPaid, OrderCancelled, OrderShipped, OrderDelivered, RefundRequested | inventory, payment, cart, notification, order (projeção) |
| `payment.payment` | payment | PaymentCompleted, PaymentFailed, PaymentRefunded | order, notification |
| `<tópico>.DLT` | cada consumidor | mensagem original + headers de erro | endpoint admin de reprocessamento |

Eventos de Seller/Category e de estoque reposto ficam internos (sem consumidor nesta versão), então não são publicados.
