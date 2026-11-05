# cart-service

Carrinho em Redis. Ao adicionar um item, consulta o catálogo de forma síncrona (preço e status atuais). Recalcula os carrinhos ao consumir `PriceChanged` e `ProductDiscontinued` de `catalog.product` (política P2). Não publica eventos (decisão #5 do Event Storming).

## API (porta 8103)

`X-Customer-Id` é injetado pelo gateway.

| Método | Caminho | Descrição |
|---|---|---|
| GET | `/cart` | Itens, subtotais e `totalCents`. Itens indisponíveis aparecem com `available=false` e não entram no total. |
| PUT | `/cart/items/{productId}` | `{quantity}` de 0 a 99; 0 remove. Respostas: 404 (produto não existe), 422 (descontinuado), 503 (catálogo fora ou lento) |
| DELETE | `/cart/items/{productId}` | Remove o item |
| DELETE | `/cart` | Limpa o carrinho. Na Fase 5 também acontece ao consumir `OrderCreated`. |

## Modelo no Redis

- `cart:<customerId>` (hash, TTL de 30 dias): campos `<productId>:qty|price|ver|name|off`.
- `cart-index:<productId>` (set): clientes com o produto no carrinho, usado para achar quem recalcular.

Preço e disponibilidade só mudam pelo script Lua [`apply-if-newer.lua`](src/main/resources/redis/apply-if-newer.lua), que aplica a mudança de forma atômica e só se a versão do produto for maior que a gravada. Com isso:
- duplicata ou evento atrasado é no-op (idempotência sem tabela de mensagens processadas);
- o recálculo nunca sobrescreve a quantidade, que fica num campo separado;
- entradas de índice de carrinhos expirados são limpas na primeira vez que o script não encontra a linha.

## Chamada ao catálogo

Usa `RestClient` com timeout de conexão de 1 s e de leitura de 2 s. Falha ou lentidão viram 503, e o carrinho existente não é afetado. Circuit breaker, retry com jitter e bulkhead entram na Fase 6 (Resilience4j).

## Testes

```bash
./gradlew :services:cart-service:test
```

`CartIT` (Testcontainers: Redis, Kafka e Schema Registry; o catálogo é um stub HTTP do JDK):
- preço vem do catálogo e o total é calculado;
- `PriceChanged` recalcula todos os carrinhos com o produto;
- duplicata e versão antiga são ignoradas, e a quantidade é preservada;
- produto descontinuado continua visível, mas sai do total;
- respostas 404, 422 e 400;
- catálogo com erro ou acima do timeout resulta em 503 sem perder o carrinho.
