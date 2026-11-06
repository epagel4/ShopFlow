# ADR-0003 — Avro com Schema Registry em vez de JSON

- **Status:** Aceito
- **Data:** 2026-11-05

## Contexto

Os eventos são a Published Language entre os contextos (ver o [Context Map](../context-map.md)). Produtores e consumidores são implantados de forma independente, então o formato precisa de um contrato verificável e de regras claras de evolução.

## Decisão

- Eventos em **Avro**, com schemas em `contracts/avro` (classes Java geradas no build).
- **Confluent Schema Registry** com compatibilidade global **BACKWARD**: um consumidor com o schema novo lê dados escritos com o schema anterior. Na prática:
  - um campo novo precisa de `default`;
  - um campo só pode ser removido se tiver default.
- `TopicRecordNameStrategy`: um tópico por agregado (preserva a ordem por chave) com vários tipos de evento, cada tipo com seu subject e sua própria linha de evolução.
- Valores monetários em centavos (`long`), sem `decimal` lógico. Cada evento carrega `eventId` (idempotência) e `version` do agregado (descarte de eventos antigos).

## Alternativas

| | Avro + Registry | JSON (sem schema) | JSON Schema + Registry | Protobuf + Registry |
|---|---|---|---|---|
| Contrato verificado na publicação | sim | não | sim | sim |
| Evolução com regra automática | sim | manual | parcial | sim |
| Tamanho da mensagem | pequeno (binário, sem nomes de campo) | grande | grande | pequeno |
| Legível sem ferramenta | não | sim | sim | não |
| Ecossistema Kafka/Connect | nativo | nativo | bom | bom |

O Protobuf seria equivalente aqui. O Avro ganhou pela integração mais madura com o Schema Registry e o Kafka Connect, e por ter compatibilidade de schema bem definida (resolução writer/reader).

## Consequências

- Quebrar um contrato falha na hora de publicar: o registry responde 409 (verificado em `infra/smoke-test.sh`). A evolução v1 → v2 do `OrderCancelled`, com produtores e consumidores das duas versões, está demonstrada e testada em [schema-evolution.md](../schema-evolution.md).
- As mensagens não são legíveis com `kafka-console-consumer`; é preciso usar `kafka-avro-console-consumer` ou o endpoint `/admin/dlt`.
- O registry vira dependência de tempo de execução, embora com cache local de schemas no cliente.
- `contracts/avro` é compartilhado no monorepo por conveniência de build. A fonte de verdade em produção é o registry, e cada consumidor declara o schema que sabe ler.
