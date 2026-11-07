# ADR-0006 — Um banco por serviço

- **Status:** Aceito
- **Data:** 2026-11-06

## Contexto

Os bounded contexts ([ADR-0001](0001-decomposicao-em-bounded-contexts.md)) precisam evoluir e ser implantados de forma independente. Se dois serviços leem e escrevem as mesmas tabelas, o schema vira um contrato implícito e não versionado: uma migração em um quebra o outro em produção, sem nenhum teste ou registry para avisar.

## Decisão

- **Cada serviço é o único dono do seu armazenamento.** Nenhum serviço conecta no banco de outro, nem para leitura.
- **Instâncias separadas** de Postgres (catalog, inventory, order, payment, notification), não só schemas separados num mesmo servidor. Usuário e senha iguais são simplificação local.
- O **store segue a necessidade** do contexto:

| Serviço | Store | Por quê |
|---|---|---|
| catalog, inventory, order, payment | Postgres | transações ACID, locks pessimistas (inventory), `CHECK` de invariantes, WAL lógico para a outbox |
| notification | Postgres | só idempotência (`processed_message`) e o mapa pedido → cliente |
| order (leitura) | MongoDB | documento desnormalizado por pedido ([ADR-0005](0005-cqrs-historico-em-mongo.md)) |
| cart | Redis | estado efêmero por cliente, TTL, script Lua condicionado por versão |
| search | Elasticsearch | busca textual e facetas |
| api-gateway | Redis | contadores do rate limiter |

- **Dados de outro contexto chegam por eventos** (read models locais: preço no carrinho, cliente do pedido no notification, produtos no search) ou por **API síncrona** com contrato verificado por Pact (disponibilidade no inventory, status do pagamento). Nunca por join entre bancos.
- Migrações com **Flyway** por serviço; `ddl-auto: validate` garante que o código e o schema batem no startup.

## Alternativas

| | Banco por serviço | Schema por serviço, mesmo servidor | Banco compartilhado |
|---|---|---|---|
| Acoplamento de schema | nenhum | baixo (disciplina) | total |
| Falha/carga de um afeta os outros | não | sim (mesmo servidor) | sim |
| Transação entre contextos | impossível: saga | possível, e tentadora | trivial |
| Custo local | 5 Postgres + Mongo + Redis + ES | 1 Postgres | 1 Postgres |
| Consultas entre contextos | eventos/APIs | joins proibidos por convenção | joins |

Schema por servidor compartilhado seria aceitável em produção para reduzir custo. Aqui os servidores separados deixam a fronteira impossível de furar e permitem o chaos test derrubar um contexto de cada vez.

## Consequências

- **Sem transações entre serviços.** A consistência entre pedido, estoque e pagamento é da saga coreografada ([ADR-0004](0004-coreografia-vs-orquestracao.md)) com compensações, e a atomicidade estado + evento é da outbox ([ADR-0002](0002-outbox-com-cdc.md)).
- **Dados duplicados** (preço no carrinho, cliente no notification, snapshot de itens no pedido) são intencionais: cada cópia tem um dono e um evento que a atualiza.
- Consultas que cruzam contextos viram read models, como o histórico do cliente, que junta pedido e pagamento.
- Custo operacional: mais instâncias, mais backups, mais conexões. O ambiente local usa ~4,3 GB de RAM com tudo de pé.
