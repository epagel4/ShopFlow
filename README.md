# ShopFlow

Marketplace orientado a eventos, feito como peça de portfólio de backend: 8 microsserviços Java 21 / Spring Boot com DDD, **saga coreografada com compensações**, **outbox transacional com Debezium**, **CQRS**, **Avro com Schema Registry**, **contract testing com Pact** e **tracing distribuído** que atravessa o Kafka.

```bash
docker compose up -d   # sobe o ecossistema inteiro (~4,3 GB de RAM); a primeira build leva alguns minutos
./demo.sh              # pedido feliz + pagamento recusado, pela API pública, com links de trace
```

## O que o demo mostra

Saída real de `./demo.sh` a partir de um stack limpo (`docker compose down -v`; ~4 min contando a build):

```text
▶ Vendedor cadastra produtos
  ✓ Caneca R$ 49,90 e Camiseta R$ 79,13 (centavos 13: o gateway de pagamento simulado sempre recusa)
  ✓ estoque: 10 unidades de cada (o inventory criou o item ao receber ProductCreated)
  ✓ busca: Caneca ShopFlow 36ab86 — Demo 36ab86

▶ Pedido feliz: 2 canecas
  pedido c2ad4c61-15b5-486c-944c-b2e7a31d1053 criado (CREATED); a saga segue por eventos
  ✓ PAID: estoque reservado → pagamento capturado
  ✓ estoque da caneca: onHand 10 → 8, reserved 0 (StockCommitted)
  resumo (gateway agrega pedido + pagamento):
    pedido PAID · pagamento COMPLETED · total 9980 centavos
  histórico do cliente (read model Mongo, GET /api/orders):
    OrderCreated → OrderReserved → PaymentCompleted → OrderPaid
  e-mails (MailHog):
    ✉ [ShopFlow] Recebemos seu pedido — pedido c2ad4c61
    ✉ [ShopFlow] Pagamento confirmado — pedido c2ad4c61
  trace: http://localhost:26686/trace/7ca10e659aedadcae7cb900102855721

▶ Pagamento recusado: 1 camiseta (compensação)
  ✓ CANCELLED por PAYMENT_FAILED: a saga desfez a reserva
  ✓ estoque da camiseta: reserved volta a 0, onHand continua 10 (StockReservationReleased)
  resumo (gateway agrega pedido + pagamento):
    pedido CANCELLED · pagamento FAILED · total 7913 centavos · motivo PAYMENT_FAILED
  histórico do cliente (read model Mongo, GET /api/orders):
    OrderCreated → OrderReserved → PaymentFailed → OrderCancelled
  e-mails (MailHog):
    ✉ [ShopFlow] Recebemos seu pedido — pedido 8567a80e
    ✉ [ShopFlow] Pedido cancelado — pedido 8567a80e
```

## Arquitetura

[Diagramas de containers (C4)](docs/architecture.md) · [Context Map](docs/context-map.md) · [Saga e compensações](docs/saga.md)

- **8 serviços**, um banco por serviço ([ADR-0006](docs/adr/0006-banco-por-servico.md)): catalog, inventory, cart, order, payment, notification, search e api-gateway.
- **Nenhum serviço publica direto no Kafka.** O evento é gravado na tabela `outbox` na mesma transação do estado, e o Debezium o publica a partir do WAL ([ADR-0002](docs/adr/0002-outbox-com-cdc.md)). O polling foi avaliado e está documentado como alternativa.
- **Saga coreografada** order ↔ inventory ↔ payment, com máquina de estados explícita no pedido, reserva de estoque com expiração, estorno de pagamento tardio e reconciliação ([ADR-0004](docs/adr/0004-coreografia-vs-orquestracao.md)).
- **Consumidores idempotentes** (dedupe por `eventId` na mesma transação do efeito, versão do agregado ou chave de negócio), retry com backoff e `*.DLT` com replay por endpoint admin.

## Critérios de aceite e onde são provados

| Critério | Evidência |
|---|---|
| Nenhum pedido inconsistente após falha injetada em qualquer serviço | `infra/chaos_test.py` derruba inventory, payment, order, notification, Mongo, Debezium e Kafka com pedidos em andamento e verifica 7 invariantes. Última execução: 40 pedidos, **0 inconsistências** ([resiliência](docs/resilience.md)) |
| Mensagem duplicada não gera efeito duplicado | ITs de cada consumidor reentregam o mesmo evento: order, inventory, payment, cart, search, notification (sem e-mail duplicado) e projeção do histórico |
| Quebra de contrato falha o CI | Pact order → inventory/payment no `./ci.sh`; renomear um campo no payment parou o pipeline no estágio 3 ([contract testing](docs/contract-testing.md)) |
| Evolução de schema sem quebrar consumidores antigos | `SchemaEvolutionIT` contra Schema Registry real: v1 ↔ v2 nos dois sentidos, e evolução incompatível recusada antes de chegar ao tópico ([evolução de schema](docs/schema-evolution.md)) |

| Requisito técnico | Onde |
|---|---|
| Resilience4j: circuit breaker, retry com backoff exponencial + jitter, bulkhead, timeout | order → inventory/payment, cart → catalog/order; provado com Toxiproxy ([resiliência](docs/resilience.md)) |
| CQRS | histórico do cliente em MongoDB, `GET /api/orders` ([ADR-0005](docs/adr/0005-cqrs-historico-em-mongo.md)) |
| Trace único gateway → order → Kafka → inventory → payment | `infra/trace_check.py` ([observabilidade](docs/observability.md)) |
| Dashboard de lag | Grafana *ShopFlow — consumo, lag e CDC*, com lag por grupo, DLT e WAL retido pelos slots do Debezium |
| Imagens < 250 MB, não-root | multi-stage com JRE jlink sobre Alpine, uid 1001: 119 MB (gateway) a 163 MB (order) |

## Screenshots

**Um checkout = um trace**, do gateway ao payment, atravessando outbox → Debezium → Kafka (header `traceparent`):

![Trace no Jaeger](docs/img/jaeger-trace.png)

**Lag de consumo**: payment-service parado durante 30 checkouts (o lag do grupo sobe a 18) e drenando a 0 assim que ele volta:

![Dashboard de lag e CDC no Grafana](docs/img/grafana-lag.png)

## Documentação

- [Event Storming](docs/event-storming.md)
- [Context Map](docs/context-map.md)
- [Arquitetura (C4 containers)](docs/architecture.md): visão síncrona e assíncrona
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
  - [0006 — Um banco por serviço](docs/adr/0006-banco-por-servico.md)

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

Imagens: build multi-stage com JRE gerada por jlink sobre Alpine e usuário não-root (uid 1001). Tamanho descomprimido de 119 MB (gateway) a 163 MB (order); o `docker images` mostra quase o dobro porque, com o image store do containerd, soma o blob comprimido e o snapshot.

## Infra local

```bash
docker compose up -d          # sobe tudo (sem --wait: ele trata a saída dos *-init como falha)
./demo.sh                     # pedido feliz + pagamento recusado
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

## Limitações conhecidas e próximos passos

**Domínio** (escopo cortado de propósito; ver o [Event Storming](docs/event-storming.md)):

- **Sem autenticação.** O gateway confia nos headers `X-Customer-Id` e `X-Seller-Id` enviados pelo cliente. Próximo passo: OIDC no gateway, que valida o JWT e injeta os headers a partir das claims.
- **Pedido sem divisão por vendedor e sem logística real.** Envio e entrega são comandos de `/admin`, e não há cadastro de clientes: o e-mail é `<customerId>@clientes.shopflow.dev`.
- **Gateway de pagamento simulado em memória.** Os resultados se perdem num restart; a idempotência por `charge-<orderId>` não sobrevive a ele.
- **Checkout sem `Idempotency-Key`** não tem proteção contra pedido duplicado. O cart sempre envia a chave ao order; o cliente HTTP é que precisa mandá-la.
- **Histórico** devolve os 50 pedidos mais recentes, sem paginação.

**Dados e operação**:

- **Outbox nunca é limpa** nos 4 serviços. Falta um job de limpeza por `created_at`.
- **WAL ilimitado por slot** (`max_slot_wal_keep_size = -1`): um Debezium parado por muito tempo enche o disco do Postgres. Existe alerta; em produção, limitar o tamanho e aceitar que um slot invalidado exige novo snapshot.
- **Nada é altamente disponível:** um broker Kafka (replicação 1) e um nó de cada banco. Redis sem persistência configurada (o carrinho se perde num restart). Credenciais fixas no `compose.yaml`.
- Com 8 GB para o Docker, a build (Testcontainers) precisa rodar com o Compose parado.

**Observabilidade**:

- O salto outbox → Debezium aparece como intervalo vazio no trace, sem span do Connect. Amostragem de 100% (demo) e sem Alertmanager: os alertas só aparecem no Prometheus.

**Contratos e entrega**:

- **O CI roda localmente** (`./ci.sh`). O workflow do GitHub Actions existe, mas o repositório ainda não foi publicado.
- Sem Pact Broker nem `can-i-deploy`: hoje consumidor e provedor são verificados no mesmo pipeline do monorepo. Os contratos cart → catalog e cart → order não têm Pact.
- Sem manifests de deploy (Kubernetes/Helm) nem testes de carga.

Próximos passos, em ordem de valor:

1. Publicar no GitHub e rodar o CI de verdade, incluindo o teste de que uma quebra de contrato falha o pipeline remoto.
2. Autenticação no gateway.
3. Pact Broker com `can-i-deploy`.
4. Limpeza da outbox e limite de WAL.
5. Teste de carga da saga (k6/Gatling) com o dashboard de lag.
6. Manifests Kubernetes com probes e HPA por lag.
