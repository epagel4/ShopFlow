# notification-service

Generic subdomain (decisão #10): envia e-mails nos marcos do pedido. Consome `order.order` e `payment.payment` e envia por SMTP para o MailHog (UI em http://localhost:8025). Porta 8106, sem API de negócio, só actuator e `/admin/dlt`.

| Evento | E-mail |
|---|---|
| `OrderCreated` | Recebemos seu pedido (com o total) |
| `OrderPaid` | Pagamento confirmado |
| `OrderShipped` | Pedido enviado |
| `OrderCancelled` | Pedido cancelado, com o motivo |
| `PaymentRefunded` | Estorno realizado (com o valor) |

## Dados

- `processed_message`: deduplicação por `eventId`.
- `order_customer`: read model mínimo `orderId → customerId`. O `OrderCreated` traz o cliente, e o `OrderCancelled` passou a trazer na v2 do schema ([evolução](../../docs/schema-evolution.md)). Os outros eventos de pedido não trazem. Como todos usam `orderId` como chave, chegam depois dele na mesma partição. Evento de pedido desconhecido é tratado como anomalia: retry e depois DLT.

Não há cadastro de clientes, então o destinatário é `<customerId>@clientes.shopflow.dev` (limitação conhecida).

## Garantia de entrega

**At-least-once:** registra o `eventId`, envia e commita.
- Falha no envio faz rollback e retry, e depois vai para o DLT.
- Falha no commit depois do envio (raro) faz a reentrega enviar de novo.
- Uma duplicata de mensagem no Kafka nunca gera e-mail duplicado.

O health não depende do SMTP: com o MailHog fora, os e-mails ficam em retry ou DLT e o serviço continua de pé.

## Testes

`NotificationIT` (Testcontainers: Postgres, Kafka, Schema Registry e MailHog):
- um e-mail por marco, mesmo com reentrega;
- cancelamento e estorno explicados no corpo do e-mail;
- evento de pedido desconhecido vai para o DLT.
