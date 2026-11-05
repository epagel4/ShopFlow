package com.shopflow.testsupport;

import static org.awaitility.Awaitility.await;

import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.subject.TopicRecordNameStrategy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/** Lê tópicos Avro desde o início e agrupa por chave, para asserções sobre eventos publicados. */
public final class EventLog implements AutoCloseable {

  private final KafkaConsumer<String, Object> consumer;
  private final List<ConsumerRecord<String, Object>> records = new ArrayList<>();

  public EventLog(String bootstrap, String registryUrl, String... topics) {
    consumer =
        new KafkaConsumer<>(
            Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                bootstrap,
                ConsumerConfig.GROUP_ID_CONFIG,
                UUID.randomUUID().toString(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                KafkaAvroDeserializer.class,
                "schema.registry.url",
                registryUrl,
                "specific.avro.reader",
                true));
    consumer.subscribe(List.of(topics));
  }

  /** Eventos já recebidos para a chave, em ordem de chegada. */
  public synchronized List<Object> forKey(Object key) {
    consumer.poll(Duration.ofMillis(300)).forEach(records::add);
    return records.stream()
        .filter(r -> key.toString().equals(r.key()))
        .map(ConsumerRecord::value)
        .toList();
  }

  /** Nomes dos tipos de evento (ex.: "OrderCreated") para a chave. */
  public List<String> typesFor(Object key) {
    return forKey(key).stream().map(v -> v.getClass().getSimpleName()).toList();
  }

  /** Espera até a chave ter pelo menos {@code count} eventos. */
  public List<String> awaitTypes(Object key, int count) {
    await().atMost(Duration.ofSeconds(60)).until(() -> forKey(key).size() >= count);
    return typesFor(key);
  }

  @SuppressWarnings("unchecked")
  public <T> T last(Object key, Class<T> type) {
    var matches = forKey(key).stream().filter(type::isInstance).toList();
    return matches.isEmpty() ? null : (T) matches.get(matches.size() - 1);
  }

  public static KafkaProducer<String, Object> avroProducer(String bootstrap, String registryUrl) {
    return new KafkaProducer<>(
        Map.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
            bootstrap,
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class,
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
            KafkaAvroSerializer.class,
            "schema.registry.url",
            registryUrl,
            "value.subject.name.strategy",
            TopicRecordNameStrategy.class.getName()));
  }

  public static void send(
      KafkaProducer<String, Object> producer, String topic, Object key, Object event) {
    try {
      producer.send(new ProducerRecord<>(topic, key.toString(), event)).get();
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  @Override
  public synchronized void close() {
    consumer.close();
  }
}
