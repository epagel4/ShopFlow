package com.shopflow.kafka;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.avro.specific.SpecificRecordBase;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Grava um evento na tabela outbox, na mesma transação da mudança de estado. O Debezium lê a tabela
 * via WAL e publica no tópico {@code aggregatetype} com chave {@code aggregateid}.
 *
 * <p>O payload já sai serializado em Avro (wire format do Schema Registry), então o Connect só
 * repassa os bytes. Tabela esperada:
 *
 * <pre>outbox(id uuid pk, aggregatetype, aggregateid, type, payload bytea, traceparent, created_at)
 * </pre>
 *
 * <p>{@code traceparent} (W3C) guarda o trace corrente; o Debezium o copia para um header Kafka e o
 * listener do consumidor continua o mesmo trace. Sem isso o trace morreria na outbox.
 */
public class OutboxWriter {

  private final JdbcTemplate jdbc;
  private final KafkaAvroSerializer serializer = new KafkaAvroSerializer();
  private final Tracer tracer;
  private final Propagator propagator;

  public OutboxWriter(
      JdbcTemplate jdbc,
      Map<String, String> schemaRegistryConfig,
      Tracer tracer,
      Propagator propagator) {
    this.jdbc = jdbc;
    this.tracer = tracer;
    this.propagator = propagator;
    serializer.configure(schemaRegistryConfig, false);
  }

  /** Todo evento tem um campo {@code eventId} (UUID), usado também como id da linha. */
  public void write(String topic, String aggregateId, SpecificRecordBase event) {
    if (!TransactionSynchronizationManager.isActualTransactionActive()) {
      throw new IllegalStateException(
          "outbox exige transação ativa: o evento tem que ser atômico com o estado");
    }
    UUID id = UUID.fromString(String.valueOf(event.get("eventId")));
    byte[] payload = serializer.serialize(topic, event);
    jdbc.update(
        "insert into outbox (id, aggregatetype, aggregateid, type, payload, traceparent)"
            + " values (?, ?, ?, ?, ?, ?)",
        id,
        topic,
        aggregateId,
        event.getSchema().getName(),
        payload,
        traceparent());
  }

  private String traceparent() {
    var context = tracer.currentTraceContext().context();
    if (context == null) {
      return null; // job agendado sem trace, por exemplo
    }
    Map<String, String> carrier = new HashMap<>();
    propagator.inject(context, carrier, Map::put);
    return carrier.get("traceparent");
  }
}
