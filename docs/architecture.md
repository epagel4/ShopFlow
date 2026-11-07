# Arquitetura (C4 — containers)

Duas visões do mesmo diagrama de containers, para não virar um emaranhado de setas.

## Síncrono: quem chama quem, e o banco de cada um

```mermaid
flowchart TB
    classDef person fill:#08427b,stroke:#052e56,color:#fff
    classDef svc fill:#1168bd,stroke:#0b4884,color:#fff
    classDef store fill:#438dd5,stroke:#2e6295,color:#fff
    classDef ext fill:#999,stroke:#6b6b6b,color:#fff

    customer([Cliente]):::person
    seller([Vendedor]):::person

    gw[api-gateway<br/><i>Spring Cloud Gateway</i><br/>rotas públicas · rate limit · agregação]:::svc
    gwredis[(Redis<br/>rate limit)]:::store

    subgraph catalogbox [catalog]
        catalog[catalog-service]:::svc
        pgc[(Postgres)]:::store
    end
    subgraph searchbox [search]
        search[search-service]:::svc
        es[(Elasticsearch)]:::store
    end
    subgraph cartbox [cart]
        cart[cart-service]:::svc
        redis[(Redis)]:::store
    end
    subgraph orderbox [order]
        order[order-service<br/>saga + CQRS]:::svc
        pgo[(Postgres<br/>escrita)]:::store
        mongo[(MongoDB<br/>histórico)]:::store
    end
    subgraph inventorybox [inventory]
        inventory[inventory-service]:::svc
        pgi[(Postgres)]:::store
    end
    subgraph paymentbox [payment]
        payment[payment-service]:::svc
        pgp[(Postgres)]:::store
    end
    pgw[Gateway de pagamento<br/><i>simulado</i>]:::ext

    customer & seller -- "HTTP /api/**" --> gw
    gw --- gwredis
    gw --> catalog & search & cart & order & inventory
    gw -- "resumo do pedido" --> payment
    cart -- "preço" --> catalog
    cart -- "POST /orders (interno)" --> order
    order -- "disponibilidade (Pact)" --> inventory
    order -- "reconciliação (Pact)" --> payment
    payment --> pgw

    catalog --- pgc
    search --- es
    cart --- redis
    order --- pgo & mongo
    inventory --- pgi
    payment --- pgp
```

## Assíncrono: outbox → Debezium → Kafka → consumidores

```mermaid
flowchart LR
    classDef svc fill:#1168bd,stroke:#0b4884,color:#fff
    classDef infra fill:#6b6b6b,stroke:#4a4a4a,color:#fff
    classDef ext fill:#999,stroke:#6b6b6b,color:#fff

    subgraph producers [Produtores: estado + evento na mesma transação]
        catalogP[catalog]:::svc
        inventoryP[inventory]:::svc
        orderP[order]:::svc
        paymentP[payment]:::svc
    end

    debezium[Debezium Connect<br/>lê o WAL da tabela outbox]:::infra
    registry[Schema Registry<br/>Avro · BACKWARD]:::infra

    subgraph kafka [Kafka · chave = id do agregado]
        tcat[[catalog.product]]:::infra
        tinv[[inventory.stock]]:::infra
        tord[[order.order]]:::infra
        tpay[[payment.payment]]:::infra
    end

    subgraph consumers [Consumidores: idempotentes · retry → *.DLT]
        searchC[search]:::svc
        cartC[cart]:::svc
        inventoryC[inventory]:::svc
        orderC[order<br/>saga + histórico]:::svc
        paymentC[payment]:::svc
        notificationC[notification]:::svc
    end
    smtp[SMTP / MailHog]:::ext

    producers -- "WAL" --> debezium
    producers -. "schemas" .-> registry
    debezium --> tcat & tinv & tord & tpay
    tcat --> searchC & cartC & inventoryC
    tinv --> orderC
    tord --> inventoryC & paymentC & cartC & notificationC & orderC
    tpay --> orderC & notificationC
    notificationC --> smtp
```

Observabilidade (Jaeger, Prometheus, Grafana, kafka-exporter e postgres-exporter) fica fora dos diagramas; está em [observability.md](observability.md).

- **Síncrono** só onde a resposta é necessária na hora: preço no carrinho, pré-checagem de estoque (com degradação), resumo do pedido e reconciliação. Os contratos são verificados por Pact ([contract-testing.md](contract-testing.md)).
- **Assíncrono** em todo o resto. Nenhum serviço publica direto no Kafka: grava na outbox e o Debezium publica ([ADR-0002](adr/0002-outbox-com-cdc.md)). Um banco por serviço ([ADR-0006](adr/0006-banco-por-servico.md)).
- A saga e suas compensações estão em [saga.md](saga.md); os relacionamentos entre contextos, no [Context Map](context-map.md).
