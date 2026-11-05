package com.shopflow.kafka;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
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
 * <pre>outbox(id uuid pk, aggregatetype, aggregateid, type, payload bytea, created_at)</pre>
 */
public class OutboxWriter {

  private final JdbcTemplate jdbc;
  private final KafkaAvroSerializer serializer = new KafkaAvroSerializer();

  public OutboxWriter(JdbcTemplate jdbc, Map<String, String> schemaRegistryConfig) {
    this.jdbc = jdbc;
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
        "insert into outbox (id, aggregatetype, aggregateid, type, payload) values (?, ?, ?, ?, ?)",
        id,
        topic,
        aggregateId,
        event.getSchema().getName(),
        payload);
  }
}
