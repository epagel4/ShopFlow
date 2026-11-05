# catalog-service

Bounded context **Catalog** (supporting): vendedores, categorias e produtos. Publica `ProductCreated`, `PriceChanged` e `ProductDiscontinued` no tópico `catalog.product` via [outbox + Debezium](../../docs/adr/0002-outbox-com-cdc.md).

## API (porta 8101)

`X-Seller-Id` é injetado pelo gateway; nesta versão não há autenticação.

| Método | Caminho | Corpo | Respostas |
|---|---|---|---|
| POST | `/sellers` | `{name, email}` | 201, 400, 409 (e-mail duplicado) |
| POST | `/categories` | `{name}` | 201, 400, 409 |
| POST | `/products` | `{sku, name, description?, categoryId, priceCents}` + `X-Seller-Id` | 201, 400, 409 (SKU duplicado no vendedor), 422 (vendedor/categoria inexistente) |
| GET | `/products/{id}` | — | 200, 404 |
| PATCH | `/products/{id}/price` | `{priceCents}` + `X-Seller-Id` | 200, 403 (outro vendedor), 404, 422 (descontinuado) |
| POST | `/products/{id}/discontinue` | `X-Seller-Id` | 200, 403, 404 |

Erros no formato RFC 7807 (`application/problem+json`). Mudar para o mesmo preço ou descontinuar duas vezes é no-op e não gera evento.

## Eventos

Cada evento carrega `eventId` (= `outbox.id`) e `version` do agregado (0 na criação, +1 por mudança). Os schemas ficam em [`contracts/avro/src/main/avro/catalog`](../../contracts/avro/src/main/avro/catalog).

## Rodar

```bash
docker compose up -d postgres-catalog schema-registry kafka debezium   # dependências
./gradlew :services:catalog-service:bootRun
```

## Testes

```bash
./gradlew :services:catalog-service:test
```

- `ProductTest`: invariantes do agregado.
- `CatalogOutboxIT` (Testcontainers: Postgres, Kafka, Schema Registry e Debezium com o conector real de `infra/debezium/catalog-outbox.json`):
  - faz REST → outbox → CDC → Kafka e verifica ordem, chave, header `eventType`, versões e o no-op;
  - verifica as respostas 403, 409, 422 e 400.
