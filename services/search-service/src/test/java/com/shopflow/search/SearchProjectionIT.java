package com.shopflow.search;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import com.shopflow.contracts.catalog.PriceChanged;
import com.shopflow.contracts.catalog.ProductCreated;
import com.shopflow.contracts.catalog.ProductDiscontinued;
import com.shopflow.testsupport.Containers;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.subject.TopicRecordNameStrategy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.elasticsearch.ElasticsearchContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "shopflow.kafka.retry.attempts=1",
      "shopflow.kafka.retry.initial-interval-ms=100"
    })
class SearchProjectionIT {

  static final KafkaContainer KAFKA = Containers.kafka();
  static final GenericContainer<?> REGISTRY = Containers.schemaRegistry(KAFKA);
  static final ElasticsearchContainer ES = Containers.elasticsearch();
  static KafkaProducer<String, Object> producer;

  static {
    Startables.deepStart(KAFKA, REGISTRY, ES).join();
  }

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) {
    r.add("KAFKA_BOOTSTRAP", KAFKA::getBootstrapServers);
    r.add("SCHEMA_REGISTRY_URL", () -> Containers.httpUrl(REGISTRY, 8081));
    r.add("ES_URL", () -> "http://" + ES.getHttpHostAddress());
  }

  @BeforeAll
  static void producer() {
    producer =
        new KafkaProducer<>(
            Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                KAFKA.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                KafkaAvroSerializer.class,
                "schema.registry.url",
                Containers.httpUrl(REGISTRY, 8081),
                "value.subject.name.strategy",
                TopicRecordNameStrategy.class.getName()));
  }

  @AfterAll
  static void closeProducer() {
    producer.close();
  }

  @Autowired TestRestTemplate http;
  @Autowired ElasticsearchClient es;

  @Test
  void eventsBuildSearchableReadModelAndDuplicatesAreIgnored() throws Exception {
    String id = UUID.randomUUID().toString();
    send(id, created(id, "Cafeteira italiana inox", 1000));
    await().atMost(Duration.ofSeconds(30)).until(() -> priceInSearch("cafeteira", id) == 1000);

    send(id, priceChanged(id, 1, 1000, 1500));
    await().atMost(Duration.ofSeconds(30)).until(() -> priceInSearch("cafeteira", id) == 1500);

    // reentrega das versões 0 e 1, depois a versão 2: as duplicatas não podem regredir o preço
    send(id, created(id, "Cafeteira italiana inox", 1000));
    send(id, priceChanged(id, 1, 1000, 1500));
    send(
        id,
        ProductDiscontinued.newBuilder()
            .setEventId(uuid())
            .setOccurredAt(Instant.now())
            .setProductId(id)
            .setVersion(2)
            .build());

    await().atMost(Duration.ofSeconds(30)).until(() -> stored(id).status().equals("DISCONTINUED"));
    assertThat(stored(id).priceCents()).isEqualTo(1500);
    // descontinuado sai da busca (após o refresh do índice)
    await().atMost(Duration.ofSeconds(10)).until(() -> priceInSearch("cafeteira", id) == -1);
  }

  @Test
  void eventThatCannotBeAppliedGoesToDltAndCanBeReplayed() throws Exception {
    String id = UUID.randomUUID().toString();
    send(id, priceChanged(id, 1, 500, 2000)); // produto ainda não existe no índice

    var dead =
        await()
            .atMost(Duration.ofSeconds(30))
            .until(() -> deadLetters(id), letters -> !letters.isEmpty())
            .get(0);
    assertThat(dead.get("originalTopic")).isEqualTo("catalog.product");
    assertThat((String) dead.get("exceptionMessage")).contains("ainda não indexado");

    send(id, created(id, "Moedor de café", 500));
    await().atMost(Duration.ofSeconds(30)).until(() -> priceInSearch("moedor", id) == 500);

    var replay =
        http.postForEntity(
            "/admin/dlt/catalog.product.DLT/{p}/{o}/replay",
            null,
            Void.class,
            dead.get("partition"),
            dead.get("offset"));
    assertThat(replay.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
    await().atMost(Duration.ofSeconds(30)).until(() -> priceInSearch("moedor", id) == 2000);

    // replay repetido é no-op (versão já aplicada)
    http.postForEntity(
        "/admin/dlt/catalog.product.DLT/{p}/{o}/replay",
        null,
        Void.class,
        dead.get("partition"),
        dead.get("offset"));
    await().during(Duration.ofSeconds(2)).until(() -> priceInSearch("moedor", id) == 2000);

    // o endpoint admin só aceita tópicos *.DLT
    assertThat(
            http.postForEntity("/admin/dlt/catalog.product/0/0/replay", null, String.class)
                .getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
  }

  @Test
  void validatesPaging() {
    assertThat(http.getForEntity("/search?size=1000", String.class).getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
  }

  // ---------- helpers ----------

  private static String uuid() {
    return UUID.randomUUID().toString();
  }

  private static ProductCreated created(String id, String name, long price) {
    return ProductCreated.newBuilder()
        .setEventId(uuid())
        .setOccurredAt(Instant.now())
        .setProductId(id)
        .setVersion(0)
        .setSellerId(uuid())
        .setSku("SKU-" + id)
        .setName(name)
        .setDescription(null)
        .setCategoryId("cat-1")
        .setCategoryName("Cozinha")
        .setPriceCents(price)
        .setCurrency("BRL")
        .build();
  }

  private static PriceChanged priceChanged(String id, long version, long oldPrice, long newPrice) {
    return PriceChanged.newBuilder()
        .setEventId(uuid())
        .setOccurredAt(Instant.now())
        .setProductId(id)
        .setVersion(version)
        .setOldPriceCents(oldPrice)
        .setNewPriceCents(newPrice)
        .setCurrency("BRL")
        .build();
  }

  private static void send(String key, SpecificRecordBase event) throws Exception {
    producer.send(new ProducerRecord<>("catalog.product", key, event)).get();
  }

  /** Preço do produto no resultado da busca, ou -1 se não aparece. */
  @SuppressWarnings("unchecked")
  private long priceInSearch(String q, String id) {
    Map<String, Object> page = http.getForObject("/search?q={q}&size=100", Map.class, q);
    return ((List<Map<String, Object>>) page.get("items"))
        .stream()
            .filter(item -> id.equals(item.get("id")))
            .mapToLong(item -> ((Number) item.get("priceCents")).longValue())
            .findFirst()
            .orElse(-1);
  }

  private ProductDocument stored(String id) throws Exception {
    return es.get(g -> g.index("products").id(id), ProductDocument.class).source();
  }

  @SuppressWarnings("unchecked")
  private List<Map<String, Object>> deadLetters(String key) {
    List<Map<String, Object>> all = http.getForObject("/admin/dlt/catalog.product.DLT", List.class);
    return all.stream().filter(l -> key.equals(l.get("key"))).toList();
  }
}
