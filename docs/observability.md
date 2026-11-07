# Observabilidade

| O quê | Onde | Como |
|---|---|---|
| Traces | Jaeger: <http://localhost:26686> | Micrometer Tracing → OpenTelemetry → OTLP HTTP |
| Métricas | Prometheus: <http://localhost:19090> | Actuator `/actuator/prometheus`, kafka-exporter, postgres-exporter |
| Dashboard | Grafana: <http://localhost:13000> → *ShopFlow — consumo, lag e CDC* | provisionado de `infra/grafana/provisioning` |
| Alertas | <http://localhost:19090/alerts> | `infra/prometheus/alerts.yml` |

## Um trace do gateway ao payment

O desafio é o salto assíncrono. O serviço não publica no Kafka: ele grava na outbox, e o Debezium publica. Sem cuidado, o trace morreria na outbox. Por isso:

1. o `OutboxWriter` grava o `traceparent` W3C do span corrente na coluna `outbox.traceparent`, na mesma transação do evento;
2. o EventRouter do Debezium copia a coluna para o header Kafka `traceparent` (`table.fields.additional.placement`);
3. a observação dos listeners do Spring Kafka (`spring.kafka.listener.observation-enabled`) extrai o header e abre o span de consumo como filho do span que gravou o evento;
4. o que esse listener grava na outbox herda o trace, e assim por diante pela saga inteira.

HTTP (gateway → cart → order → inventory) é instrumentado automaticamente: `RestClient.Builder` e `WebClient.Builder` injetados e a observabilidade do Spring Cloud Gateway.

`python3 infra/trace_check.py` envia um checkout com `traceparent` conhecido e falha se o Jaeger não tiver, num único trace, a cadeia gateway → cart → order → inventory → order → payment → order → inventory. Saída real (2026-11-06):

```
api-gateway            http post                                       1693.2 ms
  api-gateway            HTTP POST
    cart-service           http post /cart/checkout
      cart-service           http post
        order-service          http post /orders                       ← grava OrderCreated na outbox
          order-service          http get                              ← pré-checagem
            inventory-service      http get /availability
          inventory-service      order.order receive                   ← OrderCreated → reserva
            order-service          inventory.stock receive             ← StockReserved → OrderReserved
              payment-service        order.order receive               ← OrderReserved → cobrança
                order-service          payment.payment receive         ← PaymentCompleted → OrderPaid
                  inventory-service      order.order receive           ← OrderPaid → baixa
                    order-service          inventory.stock receive     ← StockCommitted
                  notification-service   order.order receive           ← e-mail "pagamento confirmado"
                order-service          payment.payment receive         ← projeção do histórico (Mongo)
              notification-service   order.order receive
              cart-service           order.order receive
          notification-service   order.order receive                   ← e-mail "recebemos seu pedido"
          order-service          order.order receive                   ← projeção do histórico
          cart-service           order.order receive                   ← limpa o carrinho
```

27 spans, 6 serviços. A amostragem é 100% (`MANAGEMENT_TRACING_SAMPLING_PROBABILITY=1.0` na compose), adequada para demo. O exporter OTLP só existe quando `MANAGEMENT_OTLP_TRACING_ENDPOINT` está definido, então os testes não exportam nada. Requisições a `/actuator` (healthcheck do Docker, scrape do Prometheus) não geram observação: um `ObservationPredicate` as descarta, senão viram milhares de traces de um span e o Jaeger em memória (`MEMORY_MAX_TRACES`) descarta os traces da saga em poucas horas.

Limitação: o tempo entre o commit da outbox e a publicação pelo Debezium aparece como um intervalo vazio entre o span do produtor e o do consumidor. Não há span do Connect. O Debezium tem integração com OpenTelemetry (`ActivateTracingSpan`), mas ela exige o agente no worker do Connect.

## Lag de consumo e CDC

Dashboard *ShopFlow — consumo, lag e CDC*:

| Painel | Métrica | Leitura |
|---|---|---|
| Lag total / por grupo e tópico | `kafka_consumergroup_lag` (kafka-exporter) | serviço parado ou lento: lag crescente no seu grupo |
| Mensagens em DLT | offset atual − mais antigo dos `*.DLT` | qualquer valor > 0 pede replay por `/admin/dlt` |
| Eventos publicados/s | `rate(kafka_topic_partition_current_offset)` | throughput por agregado |
| Consumo por grupo | `spring_kafka_listener_seconds` (observação dos listeners) | msg/s, tempo médio e tentativas com erro |
| WAL retido por slot | `pg_replication_slot_slot_current_wal_lsn − …_confirmed_flush_lsn` | Debezium parado: a outbox acumula e o Postgres retém WAL |
| Slot ativo | `pg_replication_slot_slot_is_active` | 0 = Debezium desconectado daquele banco |
| HTTP | `http_server_requests_seconds` (histograma), `resilience4j_circuitbreaker_state` | req/s, p95 e circuitos abertos |

Demonstração feita em 2026-11-06: com o payment-service parado, 30 checkouts deixaram o grupo `payment-service` com **lag 60** (30 `OrderCreated` + 30 `OrderReserved`). O lag ficou estável enquanto o serviço estava fora e **voltou a 0 cerca de 20 s depois do restart**, com os 30 pedidos pagos.

Alertas (`infra/prometheus/alerts.yml`): lag acima de 100 por 2 min, DLT com mensagens, slot retendo mais de 100 MiB de WAL por 5 min e circuit breaker aberto. Não há Alertmanager local; os alertas aparecem no Prometheus.

Risco operacional registrado: `max_slot_wal_keep_size` é ilimitado (padrão). Um Debezium parado por muito tempo pode encher o disco do Postgres. Em produção, limite o tamanho, aceitando que um slot invalidado exige novo snapshot, e use o alerta de WAL retido.
