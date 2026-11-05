# search-service

Read model de produtos no Elasticsearch, alimentado apenas por eventos do tópico `catalog.product`. Não tem banco próprio nem chama outros serviços.

## API (porta 8107)

| Método | Caminho | Descrição |
|---|---|---|
| GET | `/search?q=&categoryId=&minPriceCents=&maxPriceCents=&page=0&size=20` | Só produtos ativos. Busca textual em nome (peso 3), descrição e categoria, com analisador `brazilian`. `size` ≤ 100, `page` ≤ 99. |
| GET | `/admin/dlt/catalog.product.DLT` | Lista as mensagens no DLT (partição, offset, chave, erro). |
| POST | `/admin/dlt/catalog.product.DLT/{partition}/{offset}/replay` | Republica a mensagem no tópico original (202). |

## Idempotência e ordem

Cada escrita no índice usa o **versionamento externo** do ES, com a `version` do agregado vinda do evento. O ES recusa (409) uma versão menor ou igual à atual, e o consumidor trata isso como evento já aplicado. Assim, reentrega, duplicata ou replay não regridem o documento, sem precisar de tabela de mensagens processadas.

`PriceChanged` e `ProductDiscontinued` leem o documento, aplicam a mudança e regravam com a versão nova. Se o produto ainda não foi indexado, a mensagem passa por retry com backoff exponencial e depois vai para `catalog.product.DLT`. Pode ser reprocessada pelo endpoint admin quando o `ProductCreated` chegar.

Tipos de evento desconhecidos são ignorados com um warning, para manter compatibilidade com eventos futuros.

## Rodar

```bash
docker compose up -d kafka kafka-init schema-registry elasticsearch
./gradlew :services:search-service:bootRun
```

## Testes

```bash
./gradlew :services:search-service:test
```

`SearchProjectionIT` (Testcontainers: Kafka, Schema Registry e Elasticsearch):
- evento vira documento pesquisável;
- duplicatas e eventos antigos não regridem o preço;
- produto descontinuado sai da busca;
- evento inaplicável vai para o DLT e o replay pelo endpoint admin o reaplica (replay repetido é no-op);
- o endpoint admin recusa tópicos que não terminam em `.DLT`.
