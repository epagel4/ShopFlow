# Contract testing (Pact) e CI

## Contratos

| Consumidor | Provedor | Interação | Provider state |
|---|---|---|---|
| order-service (`InventoryClient`) | inventory-service | `GET /availability?productIds=…` → `{items:[{productId (uuid), available (inteiro)}]}` | `produto com estoque` |
| | | produto desconhecido → `{items: []}` | `produto inexistente` |
| order-service (`PaymentClient`) | payment-service | `GET /payments/{orderId}` → `{orderId (uuid), status (PENDING\|COMPLETED\|FAILED\|REFUNDED)}` | `pagamento concluído` |
| | | sem pagamento → 404 | `pedido sem pagamento` |

O contrato descreve só o que o consumidor usa: o provedor pode acrescentar campos (o `payment` devolve também `paymentId`, `amountCents` e `failureReason`), mas não pode remover, renomear ou mudar o tipo de um campo usado, nem mudar o status HTTP.

- **Consumidor:** `InventoryContractTest` e `PaymentContractTest` (order-service) exercitam os clientes HTTP reais contra o mock server do Pact e geram `build/pacts/order-service-*.json`.
- **Provedores:** `InventoryProviderContractTest` e `PaymentProviderContractTest` sobem a aplicação real (Spring Boot + Postgres/Kafka via Testcontainers). Os provider states montam os dados, e cada interação do pact é reexecutada contra a API verdadeira.

Os testes de contrato têm `@Tag("contract")` e rodam na task Gradle `contractTest`, separada do `test`. A task dos provedores depende da do consumidor e declara `build/pacts` como entrada, então um pact alterado força a reverificação.

## Pipeline

`./ci.sh` é o pipeline, e o workflow [`.github/workflows/ci.yml`](../.github/workflows/ci.yml) apenas o executa, então o resultado local é o mesmo do remoto:

1. compilação e formatação (Spotless);
2. **consumidor gera os pacts**;
3. **provedores verificam os pacts**, e o pipeline falha aqui se um contrato quebrar;
4. testes unitários e de integração.

## Quebra de contrato faz o CI falhar

Demonstração feita em 2026-11-05: o payment-service renomeou `status` para `state` em `PaymentView`, uma mudança que parece inofensiva para quem mexe só no provedor. Compilação e testes do próprio payment continuariam verdes. O pipeline parou no estágio 3:

```
══ 1/4 compilação e formatação
══ 2/4 contratos — consumidor (order-service) gera os pacts
══ 3/4 contratos — provedores (inventory, payment) verificam os pacts
PaymentProviderContractTest > verify > order-service - status do pagamento de um pedido cobrado FAILED

1) Verifying a pact between order-service and payment-service - status do pagamento de um pedido cobrado has a matching body
    1.1) body: $ Actual map is missing the following keys: status
        {
          "orderId": "0f0f0f0f-0000-4000-8000-0000000000a1",
        -  "status": "COMPLETED"
        +  "paymentId": "7fefa9ee-…",
        +  "state": "COMPLETED"
        }

✗ CI FALHOU no estágio: 3/4 contratos — provedores (inventory, payment) verificam os pacts
```

Para reproduzir: troque `String status` por `String state` em `services/payment-service/src/main/java/com/shopflow/payment/PaymentController.java` e rode `./ci.sh`.

## Próximos passos

- **Pact Broker / PactFlow:** publicar os pacts por versão e branch, e usar `can-i-deploy` antes de cada deploy, para que provedor e consumidor sejam versionados de forma independente. Hoje os dois são verificados juntos, no mesmo monorepo e no mesmo pipeline.
- **Contratos de mensagens:** os eventos Kafka já são contratos verificados pelo Schema Registry (compatibilidade BACKWARD, ver [ADR-0003](adr/0003-avro-vs-json.md)). Pacts de mensagem seriam redundantes enquanto todos os consumidores usam Avro.
- **cart → catalog e cart → order:** candidatos aos próximos contratos HTTP.
