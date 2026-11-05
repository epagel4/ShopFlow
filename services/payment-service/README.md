# payment-service

Bounded context **Payment** (core). Cobra pedidos reservados (`OrderReserved`) e estorna quando pedido (`RefundRequested`) por um gateway simulado. Publica `PaymentCompleted`, `PaymentFailed` e `PaymentRefunded` no tópico `payment.payment` (chave = `orderId`) via outbox + Debezium.

## Idempotência sem tabela de mensagens processadas

A chamada ao gateway não pode ficar dentro da transação do banco, então uma marcação de "evento processado" não seria atômica com o efeito. A idempotência vem de duas chaves:

1. **Chave de negócio:** um pagamento por pedido (`unique(order_id)`).
2. **Chave de idempotência do gateway:** `charge-<orderId>` e `refund-<orderId>`. A mesma chave devolve o mesmo resultado, sem cobrar de novo.

O fluxo de cobrança tem três passos: (tx 1) cria o pagamento como PENDING, chama o gateway e (tx 2) grava o resultado e o evento na outbox, só se o pagamento ainda estiver PENDING.
- Se o serviço cair entre a cobrança e o passo 2, a reentrega cobra de novo com a mesma chave e recebe o mesmo resultado.
- Se a reentrega acontecer depois do passo 2, ela encontra um estado final e não faz nada.

## Gateway simulado

| Configuração | Variável de ambiente | Efeito |
|---|---|---|
| `payment.gateway.decline-rate` | `PAYMENT_DECLINE_RATE` | Probabilidade de recusa (vira `PaymentFailed`) |
| `payment.gateway.error-rate` | `PAYMENT_ERROR_RATE` | Probabilidade de erro técnico (retry com backoff e depois DLT) |
| `payment.gateway.latency` | `PAYMENT_LATENCY` | Latência simulada |

Gatilhos determinísticos para testes e demo:
- valor com centavos **13** é sempre recusado;
- valor com centavos **99** sempre dá erro técnico.

Limitação: os resultados do gateway ficam em memória e se perdem num restart (um gateway real os persiste).

## API (porta 8105)

| Método | Caminho | Descrição |
|---|---|---|
| GET | `/payments/{orderId}` | `{paymentId, status, amountCents, failureReason}` ou 404. Usado pela reconciliação do order-service, pela agregação do gateway e pelo contrato Pact (Fase 7). |
| GET/POST | `/admin/dlt/...` | Inspeção e replay de DLT |

## Testes

```bash
./gradlew :services:payment-service:test
```

`PaymentIT` (Testcontainers: Postgres, Kafka, Schema Registry e Debezium):
- reentrega e evento duplicado resultam numa única cobrança;
- recusa publica `PaymentFailed`;
- estorno aplicado uma vez só;
- gateway fora do ar leva a mensagem ao DLT, sem cobrar nem publicar nada.
