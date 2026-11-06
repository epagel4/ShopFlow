package com.shopflow.contracts;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.shopflow.contracts.order.CancellationReason;
import com.shopflow.contracts.order.OrderCancelled;
import com.shopflow.testsupport.Containers;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.subject.TopicRecordNameStrategy;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;

/**
 * Evolução do {@code OrderCancelled} v1 → v2 ({@code customerId} opcional com default) no Schema
 * Registry real, com compatibilidade BACKWARD e o mesmo subject name strategy dos serviços.
 *
 * <p>Num deploy gradual convivem produtores e consumidores das duas versões; os quatro sentidos
 * precisam funcionar, e uma evolução errada precisa ser barrada antes de chegar ao tópico.
 */
class SchemaEvolutionIT {

  static final KafkaContainer KAFKA = Containers.kafka();
  static final GenericContainer<?> REGISTRY = Containers.schemaRegistry(KAFKA);

  static {
    Startables.deepStart(KAFKA, REGISTRY).join();
  }

  static final String URL = Containers.httpUrl(REGISTRY, 8081);
  static final Schema V1 = schema("OrderCancelled-v1.avsc");
  static final Schema V2 = OrderCancelled.getClassSchema();
  static final Schema BREAKING = schema("OrderCancelled-breaking.avsc");
  static final CachedSchemaRegistryClient REGISTRY_CLIENT = new CachedSchemaRegistryClient(URL, 10);

  @AfterAll
  static void close() throws IOException {
    REGISTRY_CLIENT.close();
  }

  @Test
  void newConsumerReadsEventFromOldProducer() {
    String topic = topic();
    byte[] v1Bytes = serializer().serialize(topic, v1Event("PAYMENT_FAILED"));

    var event = (OrderCancelled) specificDeserializer().deserialize(topic, v1Bytes);

    assertThat(event.getReason()).isEqualTo(CancellationReason.PAYMENT_FAILED);
    assertThat(event.getCustomerId()).isNull(); // default do campo novo
  }

  @Test
  void oldConsumerReadsEventFromNewProducer() throws Exception {
    String topic = topic();
    serializer().serialize(topic, v1Event("OTHER")); // subject começa na v1, como em produção
    String customer = UUID.randomUUID().toString();
    byte[] v2Bytes = serializer().serialize(topic, v2Event(customer)); // registra a v2

    var old = (GenericRecord) genericDeserializer().deserialize(topic, v2Bytes, V1);

    assertThat(old.getSchema().getField("customerId")).isNull(); // campo desconhecido é ignorado
    assertThat(old.get("reason")).hasToString("OUT_OF_STOCK");
    assertThat(old.get("orderId")).hasToString("0f0f0f0f-0000-4000-8000-0000000000c1");
    assertThat(REGISTRY_CLIENT.getAllVersions(subject(topic))).containsExactly(1, 2);
  }

  @Test
  void eachVersionReadsItsOwnEvents() {
    String topic = topic();
    String customer = UUID.randomUUID().toString();
    serializer().serialize(topic, v1Event("OTHER"));
    byte[] v2Bytes = serializer().serialize(topic, v2Event(customer));

    var event = (OrderCancelled) specificDeserializer().deserialize(topic, v2Bytes);

    assertThat(event.getCustomerId()).isEqualTo(customer);
  }

  @Test
  void breakingEvolutionIsRejectedBeforeReachingTheTopic() throws Exception {
    String topic = topic();
    serializer().serialize(topic, v1Event("OTHER"));

    assertThat(REGISTRY_CLIENT.testCompatibility(subject(topic), new AvroSchema(BREAKING)))
        .isFalse();
    assertThat(REGISTRY_CLIENT.testCompatibility(subject(topic), new AvroSchema(V2))).isTrue();

    var breaking = new GenericData.Record(BREAKING);
    breaking.put("eventId", UUID.randomUUID().toString());
    breaking.put("occurredAt", Instant.now().toEpochMilli());
    breaking.put("orderId", UUID.randomUUID().toString());
    breaking.put(
        "reason", new GenericData.EnumSymbol(BREAKING.getField("reason").schema(), "OTHER"));
    breaking.put("customerId", UUID.randomUUID().toString());
    // o produtor que tentasse publicar com o schema quebrado falha no registro (HTTP 409)
    assertThatThrownBy(() -> serializer().serialize(topic, breaking))
        .isInstanceOf(SerializationException.class)
        .hasStackTraceContaining("incompatible");
    assertThat(REGISTRY_CLIENT.getAllVersions(subject(topic))).containsExactly(1);
  }

  // ---------- helpers ----------

  private static GenericRecord v1Event(String reason) {
    var record = new GenericData.Record(V1);
    record.put("eventId", UUID.randomUUID().toString());
    record.put("occurredAt", Instant.now().toEpochMilli());
    record.put("orderId", UUID.randomUUID().toString());
    record.put("reason", new GenericData.EnumSymbol(V1.getField("reason").schema(), reason));
    return record;
  }

  private static OrderCancelled v2Event(String customer) {
    return OrderCancelled.newBuilder()
        .setEventId(UUID.randomUUID().toString())
        .setOccurredAt(Instant.now())
        .setOrderId("0f0f0f0f-0000-4000-8000-0000000000c1")
        .setReason(CancellationReason.OUT_OF_STOCK)
        .setCustomerId(customer)
        .build();
  }

  /** Tópico próprio por teste: cada um começa com o subject vazio. */
  private static String topic() {
    return "order.order." + UUID.randomUUID();
  }

  private static String subject(String topic) {
    return topic + "-" + OrderCancelled.getClassSchema().getFullName();
  }

  private static Map<String, Object> config(boolean specific) {
    return Map.of(
        "schema.registry.url", URL,
        "value.subject.name.strategy", TopicRecordNameStrategy.class.getName(),
        "specific.avro.reader", specific);
  }

  private static KafkaAvroSerializer serializer() {
    var serializer = new KafkaAvroSerializer();
    serializer.configure(config(false), false);
    return serializer;
  }

  private static KafkaAvroDeserializer specificDeserializer() {
    var deserializer = new KafkaAvroDeserializer();
    deserializer.configure(config(true), false);
    return deserializer;
  }

  private static KafkaAvroDeserializer genericDeserializer() {
    var deserializer = new KafkaAvroDeserializer();
    deserializer.configure(config(false), false);
    return deserializer;
  }

  private static Schema schema(String file) {
    try (InputStream in = SchemaEvolutionIT.class.getResourceAsStream("/evolution/" + file)) {
      return new Schema.Parser().parse(in);
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }
}
