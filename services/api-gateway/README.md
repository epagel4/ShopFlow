# api-gateway

Porta de entrada pública (porta 8100), feita com Spring Cloud Gateway (WebFlux). Faz roteamento, rate limit e agregação de respostas.

## Rotas

As rotas formam uma **lista explícita** do que é público. Não há um `/**` por serviço.

| Público | Vai para | Observação |
|---|---|---|
| `POST /api/catalog/sellers`, `/api/catalog/categories`, `/api/catalog/products/**` | catalog `/sellers`, `/categories`, `/products/**` | |
| `GET /api/search` | search `/search` | |
| `/api/stock/**` | inventory `/stock/**` | |
| `/api/cart`, `/api/cart/**` | cart `/cart/**` | Inclui `POST /api/cart/checkout` |
| `GET /api/orders` | order | Histórico do cliente (read model Mongo) |
| `GET /api/orders/{id}`, `POST /api/orders/{id}/cancel` | order | |
| `GET /api/orders/{id}/summary` | agregação local | Pedido + pagamento |

**Não exposto:**
- `POST /orders`, que aceita preços do chamador; só o cart pode chamá-lo;
- `/admin/**` (DLT, envio e entrega);
- `/availability`;
- os `/actuator` dos serviços.

Caminhos com `..` ou com `.`, `/` e `\` codificados recebem **400** antes do roteamento ([`PathTraversalFilter`](src/main/java/com/shopflow/gateway/PathTraversalFilter.java)). Sem isso, `/api/stock/../availability` chegaria ao Tomcat do inventory e seria normalizado para o endpoint interno.

## Rate limit

`RequestRateLimiter` com Redis, em todas as rotas (inclusive a agregação, que passa por uma rota `forward:`). A chave é `X-Customer-Id`, depois `X-Seller-Id`, depois o IP. O padrão é 20 req/s com rajada de 40, configurável por `RATE_LIMIT_REPLENISH` e `RATE_LIMIT_BURST`. Acima disso, a resposta é **429**.

## Agregação `GET /api/orders/{id}/summary`

1. Busca `GET /orders/{id}` com o `X-Customer-Id`. O order-service devolve 404 para pedidos de outro cliente, e o gateway repassa o 404.
2. **Só depois** busca `GET /payments/{id}`, com timeout de 1 s. Pagamento inexistente vira `payment: null`. Payment lento ou fora vira `payment: null, paymentUnavailable: true`, com resposta 200.

## Limitação

Não há autenticação (ADR-0001). Os headers `X-Customer-Id` e `X-Seller-Id` vêm do cliente como estão. Com um IdP, o gateway derivaria esses headers do token e descartaria os recebidos.

## Testes

`GatewayIT` (Testcontainers: Redis; um `HttpStub` faz papel de todos os serviços):
- reescrita de caminhos e repasse de headers;
- endpoints internos e travessia de caminho, incluindo as variantes codificadas;
- 429 por cliente;
- agregação completa, agregação degradada (em menos de 2,5 s) e pedido de outro cliente sem consulta ao pagamento.
