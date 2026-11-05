package com.shopflow.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * Inspeção e reprocessamento manual de Dead Letter Topics. O replay republica os bytes originais no
 * tópico de origem; o consumidor é idempotente, então replay repetido não duplica efeito.
 */
@RestController
@RequestMapping("/admin/dlt")
public class DeadLetterController {

  private static final Duration TIMEOUT = Duration.ofSeconds(10);

  private final DeadLetterPublisher publisher;
  private final KafkaProperties kafka;

  public DeadLetterController(DeadLetterPublisher publisher, KafkaProperties kafka) {
    this.publisher = publisher;
    this.kafka = kafka;
  }

  public record DeadLetterView(
      int partition,
      long offset,
      String key,
      String originalTopic,
      String exceptionMessage,
      Instant timestamp) {

    static DeadLetterView of(ConsumerRecord<String, byte[]> r) {
      return new DeadLetterView(
          r.partition(),
          r.offset(),
          r.key(),
          header(r, KafkaHeaders.DLT_ORIGINAL_TOPIC),
          header(r, KafkaHeaders.DLT_EXCEPTION_MESSAGE),
          Instant.ofEpochMilli(r.timestamp()));
    }
  }

  @GetMapping("/{topic}")
  public List<DeadLetterView> list(@PathVariable String topic) {
    requireDlt(topic);
    try (var consumer = consumer()) {
      var partitions =
          consumer.partitionsFor(topic, TIMEOUT).stream()
              .map(p -> new TopicPartition(topic, p.partition()))
              .toList();
      if (partitions.isEmpty()) {
        return List.of();
      }
      consumer.assign(partitions);
      consumer.seekToBeginning(partitions);
      Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
      var out = new ArrayList<DeadLetterView>();
      long deadline = System.nanoTime() + TIMEOUT.toNanos();
      while (partitions.stream().anyMatch(tp -> consumer.position(tp) < end.get(tp))) {
        if (System.nanoTime() > deadline) {
          throw new ResponseStatusException(HttpStatus.GATEWAY_TIMEOUT, "leitura do DLT expirou");
        }
        consumer.poll(Duration.ofMillis(200)).forEach(r -> out.add(DeadLetterView.of(r)));
      }
      return out;
    }
  }

  @PostMapping("/{topic}/{partition}/{offset}/replay")
  public ResponseEntity<Void> replay(
      @PathVariable String topic, @PathVariable int partition, @PathVariable long offset)
      throws Exception {
    requireDlt(topic);
    var record = find(topic, partition, offset);
    String original = header(record, KafkaHeaders.DLT_ORIGINAL_TOPIC);
    if (original == null) {
      throw new ResponseStatusException(
          HttpStatus.UNPROCESSABLE_ENTITY, "registro sem header de tópico original");
    }
    var replay = new ProducerRecord<String, byte[]>(original, null, record.key(), record.value());
    for (Header h : record.headers()) {
      if (!h.key().startsWith("kafka_dlt-")) {
        replay.headers().add(h);
      }
    }
    publisher.raw().send(replay).get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    return ResponseEntity.accepted().build();
  }

  private ConsumerRecord<String, byte[]> find(String topic, int partition, long offset) {
    if (partition < 0 || offset < 0) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "partição e offset >= 0");
    }
    try (var consumer = consumer()) {
      if (partition >= consumer.partitionsFor(topic, TIMEOUT).size()) {
        throw new ResponseStatusException(HttpStatus.NOT_FOUND, "partição inexistente");
      }
      var tp = new TopicPartition(topic, partition);
      consumer.assign(List.of(tp));
      if (offset >= consumer.endOffsets(List.of(tp)).get(tp)) {
        throw new ResponseStatusException(HttpStatus.NOT_FOUND, "offset inexistente");
      }
      consumer.seek(tp, offset);
      long deadline = System.nanoTime() + TIMEOUT.toNanos();
      while (System.nanoTime() < deadline) {
        for (var r : consumer.poll(Duration.ofMillis(200)).records(tp)) {
          if (r.offset() == offset) {
            return r;
          }
          if (r.offset() > offset) { // offset removido por retenção/compactação
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "offset inexistente");
          }
        }
      }
      throw new ResponseStatusException(HttpStatus.GATEWAY_TIMEOUT, "leitura do DLT expirou");
    }
  }

  // trust boundary: o endpoint só lê tópicos de DLT, nunca um tópico arbitrário
  private static void requireDlt(String topic) {
    if (!topic.endsWith(DeadLetterPublisher.DLT_SUFFIX)) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "apenas tópicos *.DLT");
    }
  }

  private KafkaConsumer<String, byte[]> consumer() {
    Map<String, Object> props = new HashMap<>(kafka.buildConsumerProperties(null));
    props.remove(ConsumerConfig.GROUP_ID_CONFIG);
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    return new KafkaConsumer<>(props);
  }

  private static String header(ConsumerRecord<?, ?> r, String name) {
    Header h = r.headers().lastHeader(name);
    return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
  }
}
