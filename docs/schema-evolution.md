# Evolução de schema (Avro)

## A mudança: `OrderCancelled` v1 → v2

O notification-service mandava e-mail de cancelamento consultando uma tabela local `pedido → cliente`, que existe só porque o `OrderCancelled` não trazia o cliente. A v2 acrescenta o campo:

```json
{"name": "customerId", "type": ["null", "string"], "default": null}
```

- **BACKWARD** (o que o registry exige): o consumidor v2 lê eventos v1, e `customerId` vem `null` pelo default.
- **FORWARD** (de brinde): o consumidor v1 lê eventos v2 e ignora o campo que não conhece.

Por isso a ordem do deploy não importa: produtores e consumidores das duas versões convivem durante o rollout. Os consumidores usam o campo quando ele vem e caem no caminho antigo quando não vem:

- **notification:** usa `customerId` do evento; se `null` (evento v1), consulta `order_customer`.
- **histórico (Mongo):** grava `customerId` se vier; senão mantém o do `OrderCreated`.
- **inventory e payment:** não usam o campo e não precisaram mudar.

## Como é testado

`contracts/avro/src/test/java/com/shopflow/contracts/SchemaEvolutionIT.java` roda contra um Schema Registry real (Testcontainers, BACKWARD, `TopicRecordNameStrategy`, os mesmos serializers dos serviços). O schema v1 está congelado em `src/test/resources/evolution/`.

| Teste | Produtor | Consumidor | Resultado |
|---|---|---|---|
| `newConsumerReadsEventFromOldProducer` | v1 | v2 (classe gerada) | lê; `customerId == null` |
| `oldConsumerReadsEventFromNewProducer` | v2 | v1 (reader schema antigo) | lê; campo novo ignorado; subject com versões 1 e 2 |
| `eachVersionReadsItsOwnEvents` | v2 | v2 | `customerId` presente |
| `breakingEvolutionIsRejectedBeforeReachingTheTopic` | `customerId` obrigatório | — | registry recusa (409); o serializer falha e nada é publicado |

Também cobrem a mudança:

- `NotificationIT.cancellationV2CarriesTheCustomerWithoutLookup`: o e-mail sai sem a tabela local;
- `OrderSagaIT`: o order publica a v2 com o cliente.

## Regras para a próxima mudança

- Campo novo: sempre com `default`; para opcional, use união com `null` primeiro.
- Remover um campo: só se ele tiver default, e depois que nenhum consumidor depender dele.
- Renomear: não; use `aliases` ou adicione o novo e depois remova o antigo.
- Novo símbolo de enum: o enum precisa de `default` (todos os enums do projeto já têm), senão o consumidor antigo falha ao ler o símbolo novo.
- Mudança incompatível de verdade: um novo tipo de evento (subject novo), publicado em paralelo durante a migração.
