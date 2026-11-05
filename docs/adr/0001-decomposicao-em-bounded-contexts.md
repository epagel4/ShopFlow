# ADR-0001 — Decomposição em bounded contexts

- **Status:** Aceito
- **Data:** 2026-11-05

## Contexto

ShopFlow é um marketplace orientado a eventos e serve de portfólio para demonstrar sagas, outbox com CDC, CQRS, contract testing e observabilidade distribuída. O Event Storming ([event-storming.md](../event-storming.md)) mostrou agrupamentos claros de agregados com linguagem e taxa de mudança próprias:

- **Product/Category/Seller**: mudam por ação do vendedor; muita leitura, pouca escrita concorrente.
- **StockItem/Reservation**: alta contenção, invariantes de quantidade e expiração temporal.
- **Cart**: efêmero, por cliente, tolera perda; não tem invariante cruzando clientes.
- **Order**: ciclo de vida longo, dono do estado da saga.
- **Payment**: integra com um terceiro instável; precisa de idempotência forte por pedido.
- **Busca** e **notificação**: sem regras de domínio, só reagem.

## Decisão

Sete bounded contexts, cada um com um serviço e um banco próprio, além de um api-gateway de infraestrutura:

| Serviço | Classificação | Agregados | Store |
|---|---|---|---|
| catalog-service | Supporting | Seller, Category, Product | Postgres |
| inventory-service | Core | StockItem (com reservas) | Postgres |
| cart-service | Supporting | Cart | Redis |
| order-service | Core | Order | Postgres (escrita) + Mongo (leitura) |
| payment-service | Core | Payment | Postgres |
| notification-service | Generic | — | Postgres (só idempotência) |
| search-service | Supporting | — (read model) | Elasticsearch |
| api-gateway | Infra | — | Redis (rate limit) |

Core = onde está a dificuldade técnica que o projeto quer mostrar (consistência entre estoque, pedido e pagamento sob falha), não necessariamente o diferencial de negócio.

Escolhas que delimitam as fronteiras (detalhe nos hot spots do Event Storming):

1. Um pedido único com itens de vários vendedores; não há sub-pedido por vendedor.
2. A reserva acontece no checkout, como passo da saga, com TTL de 15 min no inventory.
3. Order é o dono do estado: o pagamento é disparado por `OrderReserved` e não por `StockReserved`.
4. O checkout é síncrono (cart → order). O cart não publica eventos e por isso não precisa de outbox.
5. Envio e entrega são comandos administrativos no order-service; não há contexto de logística.
6. Não há contexto de identidade: o gateway injeta `X-Customer-Id`/`X-Seller-Id`.
7. Seller fica dentro de Catalog, porque nesta versão ninguém mais precisa do modelo de vendedor.

## Alternativas consideradas

- **Inventory dentro de Catalog.** Reduz um serviço, mas mistura escrita de alta contenção (reservas) com leitura de catálogo, e elimina a saga entre estoque e pedido, que é o objetivo do projeto. Rejeitada.
- **Payment dentro de Order.** Simplifica a saga, mas acopla o ciclo de vida do pedido à instabilidade do gateway externo e remove o segundo provider de Pact. Rejeitada.
- **Search como projeção dentro de Catalog.** Viável, mas separar mostra uma projeção alimentada só por eventos, com rebuild independente. Mantida separada.
- **Notification embutida em cada serviço.** Duplicaria templates e SMTP, e espalharia a idempotência. Rejeitada.
- **Serviços de Seller, Shipping e Identity.** Sem regra de domínio relevante nesta versão; seriam CRUD distribuído. Adiados (ver "Limitações conhecidas").

## Consequências

**Positivas**
- Cada contexto escala, falha e é implantado de forma isolada; as falhas injetadas pelo [chaos test](../resilience.md) têm fronteiras claras.
- A saga cruza três contextos core e exercita as compensações reais (liberar estoque, estornar, cancelar).
- Banco por serviço impede integração via banco: toda integração passa por eventos Avro ou HTTP com contrato.

**Negativas / custos**
- Oito processos, mais a infra, no Compose local, com consumo alto de memória. Mitigação: imagens enxutas, heap limitado e perfil Compose para rodar subconjuntos.
- Consistência eventual entre pedido, estoque e pagamento, que exige idempotência, DLT, reconciliação (P16) e testes de corrida.
- Order ↔ Inventory/Payment é uma Partnership: mudanças de evento exigem coordenação, amortecida pela compatibilidade BACKWARD e pelo Pact.

**Limitações conhecidas** (vão para o README final)
- Sem divisão de pedido por vendedor, sem logística real, sem autenticação/autorização.
- Carrinho em Redis pode ser perdido se o Redis cair sem persistência.
