# ADR-0004 — Saga coreografada em vez de orquestrada

- **Status:** Aceito
- **Data:** 2026-11-05

## Contexto

O fluxo de pedido cruza três contextos core: order, inventory e payment. As compensações são liberar estoque, cancelar o pedido e estornar o pagamento. Há duas formas de coordenar isso:

- **Orquestração:** um coordenador, por exemplo um `OrderSaga` no order-service ou um engine como Temporal ou Camunda, envia comandos (`ReserveStock`, `Charge`) e recebe respostas.
- **Coreografia:** cada serviço reage a eventos de domínio dos outros, sem coordenador.

## Decisão

**Coreografia**, com o order-service como **dono do estado** do pedido:
- O payment reage a `OrderReserved`, e não a `StockReserved`, de modo que só o order decide quando o pedido pode ser cobrado (decisão #4 do Event Storming).
- O order mantém a máquina de estados explícita (`OrderStatus`) e é o único que emite `OrderCancelled` e `RefundRequested`.
- Os outros serviços publicam fatos (`StockReserved`, `PaymentFailed`) e não comandos.

## Por quê

- Com 3 participantes e uma linha principal, os fluxos ainda cabem em [3 diagramas](../saga.md).
- Cada serviço só conhece os eventos que consome. Inventory e payment não dependem de um contrato de comandos do order.
- Os eventos são reaproveitados sem custo. Notification, search e a projeção CQRS consomem os mesmos fatos que a saga usa.
- Não há um componente central cuja queda pare todos os pedidos.

## Custos aceitos

- **O fluxo não está em um único lugar.** Mitigações: a máquina de estados tem uma matriz de transições testada exaustivamente (`OrderStateMachineTest`), os diagramas de sequência ficam versionados e o trace distribuído vem na Fase 9.
- **Ciclos de eventos são possíveis** (order ↔ inventory ↔ payment). Mitigação: cada transição só acontece a partir de um estado específico, e eventos fora de hora são no-op.
- **Timeouts são distribuídos.** Não há um coordenador com timer; quem expira é a reserva do inventory (TTL), e o order reage. Uma reconciliação por consulta (`GET /payments/{orderId}`) encurta atrasos de eventos de pagamento ([resiliência](../resilience.md)).

## Quando mudar para orquestração

- Mais de 4 ou 5 participantes, ou ramificações condicionais (frete, antifraude, split por vendedor).
- Necessidade de auditoria do "passo em que a saga está" como entidade própria.
- Compensações que dependem da ordem exata dos passos.

Nesse caso, a máquina de estados do order vira o orquestrador (comandos explícitos em tópicos `*.commands`), e os eventos atuais continuam como Published Language.
