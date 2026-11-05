package com.shopflow.catalog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.shopflow.contracts.catalog.PriceChanged;
import com.shopflow.contracts.catalog.ProductCreated;
import com.shopflow.contracts.catalog.ProductDiscontinued;
import com.shopflow.testsupport.Containers;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;

/** REST → tabela outbox → Debezium (CDC) → Kafka, com o conector real de infra/debezium. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class CatalogOutboxIT {

  static final KafkaContainer KAFKA = Containers.kafka();
  static final GenericContainer<?> REGISTRY = Containers.schemaRegistry(KAFKA);
  static final PostgreSQLContainer<?> POSTGRES = Containers.postgres("postgres-catalog", "catalog");
  static final GenericContainer<?> DEBEZIUM = Containers.debezium(KAFKA);
  static boolean connectorRegistered;

  static {
    Startables.deepStart(KAFKA, REGISTRY, POSTGRES, DEBEZIUM).join();
  }

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) {
    r.add("DB_URL", POSTGRES::getJdbcUrl);
    r.add("SCHEMA_REGISTRY_URL", () -> Containers.httpUrl(REGISTRY, 8081));
  }

  @Autowired TestRestTemplate http;
  KafkaConsumer<String, Object> consumer;
  final List<ConsumerRecord<String, Object>> received = new ArrayList<>();

  @BeforeEach
  void setUp() throws Exception {
    // a tabela outbox precisa existir (Flyway roda no start do contexto) antes do conector
    if (!connectorRegistered) {
      Containers.registerConnector(DEBEZIUM, "catalog-outbox");
      connectorRegistered = true;
    }
    consumer =
        new KafkaConsumer<>(
            Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG,
                UUID.randomUUID().toString(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                KafkaAvroDeserializer.class,
                "schema.registry.url",
                Containers.httpUrl(REGISTRY, 8081),
                "specific.avro.reader",
                true));
    consumer.subscribe(List.of("catalog.product"));
  }

  @AfterEach
  void tearDown() {
    consumer.close();
  }

  @Test
  void productLifecycleIsPublishedThroughOutbox() {
    UUID seller = registerSeller();
    UUID category = createCategory();
    var created = createProduct(seller, category, "SKU-" + UUID.randomUUID(), 4990);
    assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    String productId = String.valueOf(created.getBody().get("id"));

    changePrice(seller, productId, 3990);
    changePrice(seller, productId, 3990); // mesmo preço: não pode gerar evento
    exchange(HttpMethod.POST, "/products/" + productId + "/discontinue", seller, null, Map.class);

    var events = awaitEvents(productId, 3);
    assertThat(events).extracting(ConsumerRecord::key).containsOnly(productId);
    assertThat(events)
        .extracting(
            r -> new String(r.headers().lastHeader("eventType").value(), StandardCharsets.UTF_8))
        .containsExactly("ProductCreated", "PriceChanged", "ProductDiscontinued");

    var c = (ProductCreated) events.get(0).value();
    assertThat(c.getPriceCents()).isEqualTo(4990);
    assertThat(c.getCategoryId()).isEqualTo(category.toString());
    assertThat(c.getVersion()).isZero();

    var p = (PriceChanged) events.get(1).value();
    assertThat(p.getOldPriceCents()).isEqualTo(4990);
    assertThat(p.getNewPriceCents()).isEqualTo(3990);
    assertThat(p.getVersion()).isEqualTo(1);

    var d = (ProductDiscontinued) events.get(2).value();
    assertThat(d.getVersion()).isEqualTo(2);

    // nada além dos 3 eventos (o PATCH com mesmo preço foi no-op)
    received.addAll(poll());
    assertThat(received.stream().filter(r -> r.key().equals(productId))).hasSize(3);
  }

  @Test
  void rejectsForeignSellerAndDuplicateSku() {
    UUID seller = registerSeller();
    UUID category = createCategory();
    String sku = "SKU-" + UUID.randomUUID();
    String productId =
        String.valueOf(createProduct(seller, category, sku, 1000).getBody().get("id"));

    assertThat(createProduct(seller, category, sku, 1000).getStatusCode())
        .isEqualTo(HttpStatus.CONFLICT);
    assertThat(changePrice(registerSeller(), productId, 1).getStatusCode())
        .isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(createProduct(UUID.randomUUID(), category, "X", 1000).getStatusCode())
        .isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
    assertThat(createProduct(seller, category, "Y", 0).getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
  }

  // ---------- helpers ----------

  private List<ConsumerRecord<String, Object>> awaitEvents(String key, int count) {
    await()
        .atMost(Duration.ofSeconds(60))
        .until(
            () -> {
              received.addAll(poll());
              return received.stream().filter(r -> r.key().equals(key)).count() >= count;
            });
    return received.stream().filter(r -> r.key().equals(key)).toList();
  }

  private List<ConsumerRecord<String, Object>> poll() {
    var out = new ArrayList<ConsumerRecord<String, Object>>();
    consumer.poll(Duration.ofMillis(500)).forEach(out::add);
    return out;
  }

  private UUID registerSeller() {
    var body = Map.of("name", "Loja", "email", UUID.randomUUID() + "@shopflow.dev");
    return UUID.fromString(
        String.valueOf(http.postForEntity("/sellers", body, Map.class).getBody().get("id")));
  }

  private UUID createCategory() {
    var body = Map.of("name", "Cozinha " + UUID.randomUUID());
    return UUID.fromString(
        String.valueOf(http.postForEntity("/categories", body, Map.class).getBody().get("id")));
  }

  @SuppressWarnings("rawtypes")
  private org.springframework.http.ResponseEntity<Map> createProduct(
      UUID seller, UUID category, String sku, long price) {
    var body =
        Map.of(
            "sku", sku, "name", "Cafeteira italiana", "categoryId", category, "priceCents", price);
    return exchange(HttpMethod.POST, "/products", seller, body, Map.class);
  }

  @SuppressWarnings("rawtypes")
  private org.springframework.http.ResponseEntity<Map> changePrice(
      UUID seller, String productId, long price) {
    return exchange(
        HttpMethod.PATCH,
        "/products/" + productId + "/price",
        seller,
        Map.of("priceCents", price),
        Map.class);
  }

  private <T> org.springframework.http.ResponseEntity<T> exchange(
      HttpMethod method, String path, UUID seller, Object body, Class<T> type) {
    var headers = new HttpHeaders();
    headers.set("X-Seller-Id", seller.toString());
    return http.exchange(path, method, new HttpEntity<>(body, headers), type);
  }
}
