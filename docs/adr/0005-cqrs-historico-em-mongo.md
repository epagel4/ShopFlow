# ADR-0005 — CQRS: histórico do cliente em MongoDB

- **Status:** Aceito
- **Data:** 2026-11-05

## Contexto

O modelo de escrita do pedido (Postgres, agregado `Order` com máquina de estados) é normalizado e otimizado para transições com lock. A tela "meus pedidos" precisa de outra coisa: todos os pedidos de um cliente, mais recentes primeiro, com itens, status do pagamento e uma linha do tempo que junta fatos do pedido **e do payment**. Montar isso no Postgres exigiria joins com dados que não pertencem ao order (status do pagamento) ou chamadas síncronas ao payment a cada consulta.

## Decisão

- **Lado de leitura separado** no próprio order-service (pacote `history`): o `OrderHistoryProjection` consome `order.order` e `payment.payment` e mantém um documento por pedido na coleção `order_history`, com índice `(customerId, createdAt desc)`.
- **Grupo de consumo próprio** (`order-history`), independente do grupo da saga. Uma projeção lenta ou quebrada não atrasa a saga, e a projeção pode ser **reconstruída do zero** apagando a coleção e resetando o offset do grupo.
- **Idempotência no próprio documento:** o update só casa se o `eventId` ainda não está na `timeline`, e grava o efeito junto com o `eventId` numa operação atômica de documento. Não precisa de tabela `processed_message` nem de transação distribuída.
- A **timeline é ordenada por `occurredAt`** (`$push` com `$sort`), porque eventos de dois tópicos chegam sem ordem relativa entre si.
- **Query:** `GET /orders` (header `X-Customer-Id`), exposto pelo gateway como `GET /api/orders`. O `POST /orders` continua interno.
- **Mongo fora do ar** segura a partição e retenta até voltar, em vez de mandar os eventos ao DLT; a regra vale para qualquer banco, na `libs/kafka-support`.

## Alternativas

| | Mongo (projeção) | View/consulta no Postgres de escrita | Serviço de leitura separado |
|---|---|---|---|
| Junta dados de pedido e pagamento | sim, por eventos | só com chamada síncrona ao payment | sim |
| Carga de leitura no banco de escrita | nenhuma | toda | nenhuma |
| Consistência | eventual (ms a s) | imediata | eventual |
| Peças a operar | +1 banco | nenhuma | +1 serviço e +1 banco |

Um serviço separado só faria sentido se outra equipe fosse dona da leitura ou se ela escalasse de forma muito diferente da escrita. Hoje o read model pertence ao mesmo bounded context, então fica no order-service.

## Consequências

- **Consistência eventual:** logo após o checkout, o pedido pode ainda não aparecer em `GET /api/orders`. O `GET /api/orders/{id}` (lado de escrita) é a leitura imediata. O chaos test (invariante 7) verifica que o histórico converge para o estado da escrita e do payment depois de falhas.
- Um documento pode existir sem `customerId` por um instante, quando um evento de pagamento chega antes do `OrderCreated`.
- Limitação conhecida: o status é o do último evento de pedido aplicado. Reprocessar da DLT um evento antigo depois de eventos mais novos regride o status até o próximo evento. A correção é carregar a versão do agregado nos eventos de pedido, como o catalog faz para o search.
