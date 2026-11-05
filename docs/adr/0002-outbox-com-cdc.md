# ADR-0002 — Transactional Outbox com CDC (Debezium)

- **Status:** Aceito
- **Data:** 2026-11-05

## Contexto

Todo serviço que publica eventos precisa que a mudança de estado e o evento sejam atômicos. Gravar no Postgres e depois publicar no Kafka (dual write) perde eventos se o processo cair entre as duas operações, ou publica eventos de transações que deram rollback.

## Decisão

1. O serviço grava o evento na tabela `outbox`, **na mesma transação** da mudança de estado (`OutboxWriter` em `libs/kafka-support`, que recusa a escrita fora de transação).
2. O **Debezium** lê a tabela pelo WAL (replicação lógica, `pgoutput`) e o SMT `EventRouter` publica:
   - no tópico = coluna `aggregatetype` (ex.: `catalog.product`);
   - com chave = `aggregateid`, o que garante a ordem por agregado na partição;
   - com o header `eventType` = coluna `type`.
3. O **payload já é Avro serializado pelo serviço**, no wire format do Schema Registry (magic byte + id do schema). O Connect usa o `BinaryDataConverter` e só repassa os bytes.
   - O schema é registrado pelo serviço, que é o dono do contrato (estratégia `TopicRecordNameStrategy`, vários tipos de evento por tópico).
   - A imagem do Debezium não precisa do conversor Avro da Confluent.
4. `outbox.id` = `eventId` do evento: a chave de idempotência dos consumidores nasce junto com a linha.
5. A configuração do conector fica versionada em `infra/debezium/<conector>.json`. O mesmo arquivo é registrado pelo `debezium-init` no Compose e pelos testes de integração.

## Alternativa: outbox com polling

Um job no próprio serviço lê `select … from outbox where published_at is null order by created_at for update skip locked limit N`, publica com um producer idempotente, marca `published_at` e faz commit.

| | CDC (Debezium) | Polling |
|---|---|---|
| Latência | ~ms (stream do WAL) | intervalo do job |
| Carga no banco | leitura do WAL | queries periódicas + updates |
| Peças a operar | Kafka Connect, slot de replicação | nenhuma além do serviço |
| Ordem | ordem de commit | ordem de `created_at` (cuidado com transações concorrentes) |
| Entrega | at-least-once | at-least-once |
| Risco operacional | slot parado retém WAL e enche o disco | job parado atrasa eventos |

O polling é a escolha certa quando não há infraestrutura de CDC disponível, ou quando o volume é baixo e a latência de segundos é aceitável. Trocar uma pela outra não muda os consumidores: o tópico, a chave e o payload são os mesmos.

## Consequências

- **Entrega at-least-once**: o Debezium pode reenviar após um restart, então todo consumidor precisa ser idempotente. O search usa versionamento externo do ES; os demais usam a tabela de mensagens processadas (a partir da Fase 4).
- O Schema Registry precisa estar acessível **no momento da escrita**, porque o serializer registra ou consulta o schema e depois o mantém em cache.
- É preciso monitorar o slot de replicação (lag e WAL retido); entra no dashboard da Fase 9.
- `shortcut:` as linhas da outbox não são apagadas. Um job de limpeza por `created_at` fica para quando o volume importar.
