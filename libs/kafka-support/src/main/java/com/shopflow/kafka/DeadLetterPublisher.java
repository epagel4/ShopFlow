package com.shopflow.kafka;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;

/**
 * Produtores usados para DLT e replay. Registro que falhou no processamento chega como objeto Avro
 * e é reserializado; registro que nem desserializou chega como byte[] e segue intacto.
 */
public class DeadLetterPublisher implements DisposableBean {

  private final DefaultKafkaProducerFactory<String, Object> avroFactory;
  private final DefaultKafkaProducerFactory<String, byte[]> rawFactory;
  private final KafkaTemplate<String, Object> avro;
  private final KafkaTemplate<String, byte[]> raw;

  public DeadLetterPublisher(KafkaProperties kafka) {
    avroFactory =
        new DefaultKafkaProducerFactory<>(producerProps(kafka, KafkaAvroSerializer.class));
    rawFactory = new DefaultKafkaProducerFactory<>(producerProps(kafka, ByteArraySerializer.class));
    avro = new KafkaTemplate<>(avroFactory);
    raw = new KafkaTemplate<>(rawFactory);
  }

  private static Map<String, Object> producerProps(
      KafkaProperties kafka, Class<?> valueSerializer) {
    Map<String, Object> props = new HashMap<>(kafka.buildProducerProperties(null));
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, valueSerializer);
    return props;
  }

  public DeadLetterPublishingRecoverer recoverer() {
    // ordem importa: o recoverer escolhe o primeiro template cuja classe aceita o valor
    Map<Class<?>, KafkaOperations<? extends Object, ? extends Object>> templates =
        new LinkedHashMap<>();
    templates.put(byte[].class, raw);
    templates.put(Object.class, avro);
    // convenção do projeto (infra/kafka/create-topics.sh): <tópico>.DLT, mesma partição
    return new DeadLetterPublishingRecoverer(
        templates,
        (record, ex) -> new TopicPartition(record.topic() + DLT_SUFFIX, record.partition()));
  }

  public static final String DLT_SUFFIX = ".DLT";

  KafkaTemplate<String, byte[]> raw() {
    return raw;
  }

  @Override
  public void destroy() {
    avroFactory.destroy();
    rawFactory.destroy();
  }
}
