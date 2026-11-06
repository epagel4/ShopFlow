# Resiliência

## Chamadas síncronas (Resilience4j)

Toda chamada HTTP entre serviços passa por quatro camadas, nesta ordem (de fora para dentro):

```
Retry (backoff exponencial + jitter) → CircuitBreaker → Bulkhead → chamada com timeout HTTP
```

| Chamada | Timeout (conexão/leitura) | Retry | Fallback | Degradação |
|---|---|---|---|---|
| cart → catalog (preço ao adicionar item) | 1 s / 2 s | 2 tentativas, 100 ms ×2 ± 50% | — | Escrita responde 503 na hora com o circuito aberto. Leitura do carrinho não depende do catálogo. |
| cart → order (checkout) | 1 s / 5 s | 2 tentativas; seguro pela `Idempotency-Key` | — | 503. 409 (sem estoque) não conta como falha do circuito. |
| order → inventory (pré-checagem) | 0,5 s / 1 s | 2 tentativas | aceitar o pedido | A saga decide pela reserva assíncrona. |
| order → payment (reconciliação) | 0,5 s / 2 s | 2 tentativas | — | O job tenta de novo no próximo ciclo. No limite, a expiração da reserva cancela o pedido. |
| gateway → order + payment (resumo) | 2 s / 1 s (timeout reativo) | — | `payment: null` | Pedido sem pagamento, com `paymentUnavailable: true`. |

Configuração do circuit breaker:
- janela de 10 chamadas, mínimo de 5;
- abre com 50% de falhas, ou com 80% de chamadas lentas (mais de 0,8 s no order e 1,5 s no cart);
- fica 10 s aberto e testa a volta com 2 chamadas em half-open.

Bulkhead: 20 chamadas concorrentes, com espera máxima de 20 ms.

O fallback fica no `@Retry`, que é o aspecto mais externo. No `@CircuitBreaker` ele converteria a falha em sucesso antes de o retry agir. Exceções de circuito aberto e de bulkhead cheio não são retentadas e caem direto no fallback.

## Assíncrono

| Falha | Comportamento |
|---|---|
| Consumidor fora | As mensagens esperam no Kafka (offset não commitado). |
| Erro ao processar | Retry com backoff exponencial (3 tentativas, de 500 ms até 10 s), depois `<tópico>.DLT`, com replay manual por `/admin/dlt`. |
| Banco do consumidor fora (Postgres, Mongo) | Não é defeito da mensagem: retry **sem limite** (backoff até 10 s), segurando a partição até o banco voltar, em vez de esvaziar o tópico para o DLT. Erros de dado continuam com 3 tentativas e DLT. |
| Debezium fora | A outbox acumula no Postgres (slot de replicação) e é publicada quando ele volta. |
| Kafka fora | Producers do Connect e consumidores retentam. A outbox garante que nada se perde. |
| Evento atrasado | Reconciliação no order (pedido parado em RESERVED consulta o payment) e TTL da reserva no inventory. |

## Como é provado

| Teste | O que injeta | O que prova |
|---|---|---|
| `OrderResilienceIT` (Toxiproxy) | Inventory com 3 s de latência, inventory fora, concorrência acima do bulkhead, payment fora na reconciliação | Pedido nunca falha por causa da pré-checagem. O circuito abre e responde em menos de 500 ms. O bulkhead rejeita e degrada. A reconciliação adia sem quebrar e depois aplica. Tudo se recupera sozinho. |
| `CartResilienceIT` (Toxiproxy) | Catalog fora, catalog com 5 s de latência, order com 503 transitório | Carrinho continua legível. A escrita falha rápido. O timeout corta a lentidão. O checkout retenta com a mesma `Idempotency-Key`. |
| `GatewayIT` | Payment lento, pedido de outro cliente, rajada de requisições, travessia de caminho | Resumo degradado, nenhum vazamento de dados de pagamento, 429 por cliente, 400 para `..` |
| `infra/chaos_test.py` (Compose) | Derruba inventory, payment, order, notification, Mongo, Debezium e Kafka, um por vez, com pedidos em andamento | **Nenhum pedido inconsistente** (ver as invariantes abaixo) |

### Invariantes do chaos test

1. Todo pedido termina em PAID ou CANCELLED, sem nada preso em CREATED ou RESERVED.
2. Pedido PAID tem pagamento COMPLETED e reserva COMMITTED.
3. Pedido CANCELLED tem pagamento ausente, FAILED ou REFUNDED (com o estorno concluído), e reserva liberada, expirada, recusada ou devolvida.
4. O estoque de cada produto é o inicial menos o vendido, com `reserved = 0`.
5. Os DLTs ficam vazios.
6. Cada pedido gera o seu e-mail.
7. O histórico do cliente (read model no Mongo, via `GET /api/orders`) converge para o status do pedido na escrita e para o status do pagamento no payment-service.

Última execução: 40 pedidos (27 PAID e 13 CANCELLED por pagamento recusado), 7 vítimas, **0 inconsistências**. Com o order-service fora, o checkout responde 503 rápido e não cria pedido; com qualquer outra vítima fora, o checkout continua aceitando pedidos.

```bash
python3 infra/chaos_test.py                    # todas as vítimas (~7 min)
python3 infra/chaos_test.py payment-service    # uma só
```
