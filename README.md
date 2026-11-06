# ShopFlow

Marketplace orientado a eventos: microsserviços com DDD, saga coreografada, outbox com Debezium, CQRS, Avro com Schema Registry, Pact e OpenTelemetry.

> Em construção, fase a fase. Concluídas: **1** (modelagem), **2** (infra local), **3** (catalog → search), **4** (cart e inventory com reservas expiráveis) **5** (saga do pedido com order e payment) **6** (resiliência, gateway e notificações) e **7** (contract testing com Pact e CI).

## Documentação

- [Event Storming](docs/event-storming.md)
- [Context Map](docs/context-map.md)
- [Saga do pedido](docs/saga.md): diagramas de sequência do caminho feliz e das compensações
- [Resiliência](docs/resilience.md): Resilience4j, Toxiproxy e chaos test com invariantes
- [Contract testing e CI](docs/contract-testing.md): Pact order → inventory/payment, pipeline que falha em quebra de contrato
- [Observabilidade](docs/observability.md): trace único do gateway ao payment atravessando a outbox, dashboard de lag e CDC
- [Evolução de schema](docs/schema-evolution.md): `OrderCancelled` v1 → v2 sem quebrar consumidores antigos
- ADRs:
  - [0001 — Decomposição](docs/adr/0001-decomposicao-em-bounded-contexts.md)
  - [0002 — Outbox com CDC](docs/adr/0002-outbox-com-cdc.md)
  - [0003 — Avro vs JSON](docs/adr/0003-avro-vs-json.md)
  - [0004 — Coreografia vs orquestração](docs/adr/0004-coreografia-vs-orquestracao.md)
  - [0005 — CQRS: histórico em Mongo](docs/adr/0005-cqrs-historico-em-mongo.md)

## Estrutura

| Módulo | Conteúdo |
|---|---|
| `contracts/avro` | Schemas Avro dos eventos (Published Language) |
| `libs/kafka-support` | Auto-configuração compartilhada: `OutboxWriter`, `ProcessedMessages` (deduplicação), retry + DLT, endpoint `/admin/dlt` |
| `libs/test-support` | Containers de teste com as mesmas imagens e aliases do Compose, Toxiproxy, `HttpStub`, `EventLog` e `MutableClock` |
| `services/api-gateway` | [README](services/api-gateway/README.md), porta 8100 (entrada pública) |
| `services/catalog-service` | [README](services/catalog-service/README.md), porta 8101 |
| `services/inventory-service` | [README](services/inventory-service/README.md), porta 8102 |
| `services/cart-service` | [README](services/cart-service/README.md), porta 8103 |
| `services/order-service` | [README](services/order-service/README.md), porta 8104 |
| `services/payment-service` | [README](services/payment-service/README.md), porta 8105 |
| `services/notification-service` | [README](services/notification-service/README.md), porta 8106 |
| `services/search-service` | [README](services/search-service/README.md), porta 8107 |

```bash
./ci.sh            # pipeline de CI: formatação → pacts do consumidor → verificação dos provedores → testes
./gradlew build    # o mesmo conjunto de verificações, sem os estágios nomeados
```

Os testes de integração sobem seus próprios containers (Testcontainers). Com 8 GB para o Docker, rode a build com o Compose parado (`docker compose stop`): com o ecossistema inteiro de pé (~4,3 GB), o Elasticsearch dos testes estoura o tempo de inicialização.

Imagens: build multi-stage com JRE gerada por jlink sobre Alpine e usuário não-root (uid 1001). Tamanho descomprimido de 117 MB (gateway) a 160 MB (order).

## Infra local

```bash
docker compose up -d          # sobe tudo (sem --wait: ele trata a saída dos *-init como falha)
infra/smoke-test.sh           # sobe e verifica cada componente e os fluxos ponta a ponta
python3 infra/chaos_test.py   # derruba um serviço por vez e verifica que nenhum pedido fica inconsistente
python3 infra/trace_check.py  # um checkout vira um único trace no Jaeger, do gateway ao payment
docker compose down -v        # derruba e apaga os volumes
```

Uso medido: ~2,6 GB de RAM só com a infra. Reserve pelo menos 8 GB de RAM e ~40 GB de disco para o Docker (só as imagens de Schema Registry, Debezium e Elasticsearch passam de 8 GB).

Portas de host que colidem com outros projetos locais usam +10000. Dentro da rede do Compose, cada serviço usa a porta padrão (`kafka:29092`, `postgres-catalog:5432`, …).

| Componente | Host | Observação |
|---|---|---|
| Kafka | `localhost:19092` | rede interna: `kafka:29092`; auto-create desligado |
| Schema Registry | http://localhost:18081 | compatibilidade global BACKWARD |
| Debezium Connect | http://localhost:8083 | converters String (chave) / ByteArray (valor) |
| Postgres catalog / inventory / order / payment / notification | `15432` / `15433` / `15434` / `15435` / `15436` | user/senha `shopflow`; os 4 primeiros com `wal_level=logical` |
| MongoDB | `localhost:27017` | read models do order-service |
| Elasticsearch | http://localhost:9200 | single-node, sem segurança |
| Redis | `localhost:16379` | carrinho e rate limit |
| MailHog | SMTP `1025`, UI http://localhost:8025 | |
| Jaeger | UI http://localhost:26686, OTLP `24317` (gRPC) / `24318` (HTTP) | |
| Prometheus | http://localhost:19090 | |
| Grafana | http://localhost:13000 | admin/admin; dashboard *ShopFlow — consumo, lag e CDC* |
| kafka-exporter | http://localhost:19308/metrics | lag por grupo de consumo |
| postgres-exporter | http://localhost:19187/probe?target=postgres-order:5432/postgres&auth_module=shopflow | slots de replicação do Debezium |
| **api-gateway** | http://localhost:8100 | entrada pública: `/api/**` |
| catalog-service | http://localhost:8101 | |
| inventory-service | http://localhost:8102 | |
| cart-service | http://localhost:8103 | |
| order-service | http://localhost:8104 | `POST /orders` e `/admin/**` são internos |
| payment-service | http://localhost:8105 | `PAYMENT_DECLINE_RATE` / `PAYMENT_ERROR_RATE` no ambiente |
| notification-service | http://localhost:8106 | e-mails em http://localhost:8025 |
| search-service | http://localhost:8107 | |

Tópicos (criados por `infra/kafka/create-topics.sh`, 3 partições cada): `catalog.product`, `inventory.stock`, `order.order`, `payment.payment` e um `.DLT` para cada.
