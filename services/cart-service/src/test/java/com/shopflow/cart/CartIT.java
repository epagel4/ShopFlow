package com.shopflow.cart;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.shopflow.contracts.catalog.PriceChanged;
import com.shopflow.contracts.catalog.ProductDiscontinued;
import com.shopflow.testsupport.Containers;
import com.sun.net.httpserver.HttpServer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.subject.TopicRecordNameStrategy;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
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
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class CartIT {

  static final KafkaContainer KAFKA = Containers.kafka();
  static final GenericContainer<?> REGISTRY = Containers.schemaRegistry(KAFKA);
  static final GenericContainer<?> REDIS = Containers.redis();

  /** Stub do catalog-service: productId → resposta. */
  record Stub(int status, String body, long delayMs) {}

  static final Map<String, Stub> CATALOG = new ConcurrentHashMap<>();
  static HttpServer catalog;
  static final Map<String, String> LAST_ORDER = new ConcurrentHashMap<>();
  static final java.util.concurrent.atomic.AtomicBoolean ORDER_REJECTS =
      new java.util.concurrent.atomic.AtomicBoolean();
  static final UUID ORDER_ID = UUID.randomUUID();
  static KafkaProducer<String, Object> producer;

  static {
    Startables.deepStart(KAFKA, REGISTRY, REDIS).join();
    try {
      catalog = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
      catalog.createContext(
          "/products/",
          exchange -> {
            String id = exchange.getRequestURI().getPath().substring("/products/".length());
            Stub stub = CATALOG.getOrDefault(id, new Stub(404, "{}", 0));
            try {
              Thread.sleep(stub.delayMs());
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            byte[] body = stub.body().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(stub.status(), body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
          });
      catalog.createContext(
          "/orders",
          exchange -> {
            LAST_ORDER.put(
                "body",
                new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            LAST_ORDER.put(
                "key", String.valueOf(exchange.getRequestHeaders().getFirst("Idempotency-Key")));
            LAST_ORDER.put(
                "customer", String.valueOf(exchange.getRequestHeaders().getFirst("X-Customer-Id")));
            boolean reject = ORDER_REJECTS.get();
            byte[] body =
                (reject
                        ? "{\"detail\":\"sem estoque\"}"
                        : "{\"id\":\"" + ORDER_ID + "\",\"status\":\"CREATED\",\"totalCents\":1}")
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(reject ? 409 : 201, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
          });
      catalog.setExecutor(java.util.concurrent.Executors.newCachedThreadPool());
      catalog.start();
    } catch (java.io.IOException e) {
      throw new IllegalStateException(e);
    }
  }

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) {
    r.add("KAFKA_BOOTSTRAP", KAFKA::getBootstrapServers);
    r.add("SCHEMA_REGISTRY_URL", () -> Containers.httpUrl(REGISTRY, 8081));
    r.add("REDIS_HOST", REDIS::getHost);
    r.add("REDIS_PORT", () -> REDIS.getMappedPort(6379));
    r.add("CATALOG_URL", () -> "http://localhost:" + catalog.getAddress().getPort());
    r.add("ORDER_URL", () -> "http://localhost:" + catalog.getAddress().getPort());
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
  static void stop() {
    producer.close();
    catalog.stop(0);
  }

  @Autowired TestRestTemplate http;

  @Test
  void addingItemsUsesCatalogPriceAndTotals() {
    UUID customer = UUID.randomUUID();
    UUID a = product("Caneca", 1000, "ACTIVE", 0);
    UUID b = product("Pires", 250, "ACTIVE", 0);
    put(customer, a, 2);
    var cart = put(customer, b, 4).getBody();
    assertThat(cart.get("totalCents")).isEqualTo(3000);

    // quantidade 0 remove; DELETE remove; DELETE /cart limpa
    assertThat(put(customer, b, 0).getBody().get("totalCents")).isEqualTo(2000);
    call(HttpMethod.DELETE, "/cart", customer, null);
    assertThat(items(customer)).isEmpty();
  }

  @Test
  void priceChangeRecalculatesEveryCartWithTheProductIgnoringStaleEvents() throws Exception {
    UUID alice = UUID.randomUUID();
    UUID bob = UUID.randomUUID();
    UUID carol = UUID.randomUUID();
    UUID p = product("Bule", 5000, "ACTIVE", 0);
    UUID other = product("Xícara", 700, "ACTIVE", 0);
    put(alice, p, 1);
    put(bob, p, 3);
    put(carol, other, 1);

    send(p, priceChanged(p, 1, 5000, 4500));
    await().atMost(Duration.ofSeconds(30)).until(() -> unitPrice(alice, p) == 4500);
    await().atMost(Duration.ofSeconds(10)).until(() -> unitPrice(bob, p) == 4500);
    assertThat(total(bob)).isEqualTo(13500);
    assertThat(unitPrice(carol, other)).isEqualTo(700);

    // duplicata e evento antigo chegando depois, seguidos de um mais novo como marcador
    send(p, priceChanged(p, 1, 5000, 4500));
    send(p, priceChanged(p, 0, 9999, 1));
    send(p, priceChanged(p, 2, 4500, 4000));
    await().atMost(Duration.ofSeconds(30)).until(() -> unitPrice(alice, p) == 4000);
    assertThat(unitPrice(bob, p)).isEqualTo(4000);
    assertThat(items(bob).get(0).get("quantity")).isEqualTo(3); // recálculo não toca quantidade
  }

  @Test
  void discontinuedProductStaysVisibleButLeavesTheTotal() throws Exception {
    UUID customer = UUID.randomUUID();
    UUID keep = product("Garfo", 300, "ACTIVE", 0);
    UUID gone = product("Faca", 900, "ACTIVE", 0);
    put(customer, keep, 1);
    put(customer, gone, 1);

    send(
        gone,
        ProductDiscontinued.newBuilder()
            .setEventId(UUID.randomUUID().toString())
            .setOccurredAt(Instant.now())
            .setProductId(gone.toString())
            .setVersion(1)
            .build());
    await().atMost(Duration.ofSeconds(30)).until(() -> total(customer) == 300);
    assertThat(items(customer))
        .filteredOn(i -> i.get("productId").equals(gone.toString()))
        .singleElement()
        .satisfies(i -> assertThat(i.get("available")).isEqualTo(false));
  }

  @Test
  void rejectsInvalidRequests() {
    UUID customer = UUID.randomUUID();
    assertThat(put(customer, UUID.randomUUID(), 1).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    UUID off = product("Velho", 100, "DISCONTINUED", 3);
    assertThat(put(customer, off, 1).getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
    UUID ok = product("Novo", 100, "ACTIVE", 0);
    assertThat(put(customer, ok, 100).getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(http.getForEntity("/cart", String.class).getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST); // sem X-Customer-Id
  }

  @Test
  void catalogFailureOrSlownessReturns503AndKeepsCart() {
    UUID customer = UUID.randomUUID();
    UUID p = product("Panela", 8000, "ACTIVE", 0);
    put(customer, p, 1);

    UUID broken = UUID.randomUUID();
    CATALOG.put(broken.toString(), new Stub(500, "{}", 0));
    assertThat(put(customer, broken, 1).getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);

    UUID slow = UUID.randomUUID();
    CATALOG.put(slow.toString(), new Stub(200, json(slow, "Lenta", 1, "ACTIVE", 0), 3000));
    assertThat(put(customer, slow, 1).getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);

    assertThat(total(customer)).isEqualTo(8000);
  }

  @Test
  void checkoutSendsOnlyAvailableItemsAndOrderCreatedEmptiesThem() throws Exception {
    UUID customer = UUID.randomUUID();
    UUID a = product("Toalha", 2500, "ACTIVE", 0);
    UUID gone = product("Tapete", 9000, "ACTIVE", 0);
    put(customer, a, 2);
    put(customer, gone, 1);
    send(
        gone,
        ProductDiscontinued.newBuilder()
            .setEventId(UUID.randomUUID().toString())
            .setOccurredAt(Instant.now())
            .setProductId(gone.toString())
            .setVersion(1)
            .build());
    await().atMost(Duration.ofSeconds(30)).until(() -> total(customer) == 5000);

    var headers = new HttpHeaders();
    headers.set("X-Customer-Id", customer.toString());
    headers.set("Idempotency-Key", "k-" + customer);
    var resp =
        http.exchange(
            "/cart/checkout", HttpMethod.POST, new HttpEntity<>(null, headers), Map.class);
    assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    assertThat(resp.getBody().get("id")).isEqualTo(ORDER_ID.toString());
    assertThat(LAST_ORDER.get("key")).isEqualTo("k-" + customer);
    assertThat(LAST_ORDER.get("customer")).isEqualTo(customer.toString());
    assertThat(LAST_ORDER.get("body"))
        .contains(a.toString())
        .contains("2500")
        .doesNotContain(gone.toString());

    // item adicionado depois do checkout não pode sumir com o OrderCreated
    UUID later = product("Sabonete", 800, "ACTIVE", 0);
    put(customer, later, 1);
    send(
        customer,
        com.shopflow.contracts.order.OrderCreated.newBuilder()
            .setEventId(UUID.randomUUID().toString())
            .setOccurredAt(Instant.now())
            .setOrderId(ORDER_ID.toString())
            .setCustomerId(customer.toString())
            .setItems(List.of(new com.shopflow.contracts.order.OrderItem(a.toString(), 2, 2500L)))
            .setTotalCents(5000L)
            .setCurrency("BRL")
            .build(),
        "order.order");
    await()
        .atMost(Duration.ofSeconds(30))
        .until(
            () -> items(customer).stream().noneMatch(i -> i.get("productId").equals(a.toString())));
    assertThat(items(customer))
        .extracting(i -> i.get("productId"))
        .containsExactlyInAnyOrder(gone.toString(), later.toString());
  }

  @Test
  void checkoutErrors() {
    UUID customer = UUID.randomUUID();
    var headers = new HttpHeaders();
    headers.set("X-Customer-Id", customer.toString());
    assertThat(
            http.exchange(
                    "/cart/checkout",
                    HttpMethod.POST,
                    new HttpEntity<>(null, headers),
                    String.class)
                .getStatusCode())
        .isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY); // vazio
    put(customer, product("Rodo", 1000, "ACTIVE", 0), 1);
    ORDER_REJECTS.set(true);
    try {
      assertThat(
              http.exchange(
                      "/cart/checkout",
                      HttpMethod.POST,
                      new HttpEntity<>(null, headers),
                      String.class)
                  .getStatusCode())
          .isEqualTo(HttpStatus.CONFLICT);
    } finally {
      ORDER_REJECTS.set(false);
    }
  }

  // ---------- helpers ----------

  private static String json(UUID id, String name, long price, String status, long version) {
    return """
        {"id":"%s","name":"%s","priceCents":%d,"status":"%s","version":%d}"""
        .formatted(id, name, price, status, version);
  }

  private static UUID product(String name, long price, String status, long version) {
    UUID id = UUID.randomUUID();
    CATALOG.put(id.toString(), new Stub(200, json(id, name, price, status, version), 0));
    return id;
  }

  private static PriceChanged priceChanged(UUID p, long version, long oldPrice, long newPrice) {
    return PriceChanged.newBuilder()
        .setEventId(UUID.randomUUID().toString())
        .setOccurredAt(Instant.now())
        .setProductId(p.toString())
        .setVersion(version)
        .setOldPriceCents(oldPrice)
        .setNewPriceCents(newPrice)
        .setCurrency("BRL")
        .build();
  }

  private static void send(UUID key, SpecificRecordBase event) throws Exception {
    send(key, event, "catalog.product");
  }

  private static void send(UUID key, SpecificRecordBase event, String topic) throws Exception {
    producer.send(new ProducerRecord<>(topic, key.toString(), event)).get();
  }

  @SuppressWarnings("rawtypes")
  private ResponseEntity<Map> put(UUID customer, UUID product, int quantity) {
    return call(HttpMethod.PUT, "/cart/items/" + product, customer, Map.of("quantity", quantity));
  }

  @SuppressWarnings("rawtypes")
  private ResponseEntity<Map> call(HttpMethod method, String path, UUID customer, Object body) {
    var headers = new HttpHeaders();
    headers.set("X-Customer-Id", customer.toString());
    return http.exchange(path, method, new HttpEntity<>(body, headers), Map.class);
  }

  @SuppressWarnings("unchecked")
  private List<Map<String, Object>> items(UUID customer) {
    return (List<Map<String, Object>>)
        call(HttpMethod.GET, "/cart", customer, null).getBody().get("items");
  }

  private long total(UUID customer) {
    return ((Number) call(HttpMethod.GET, "/cart", customer, null).getBody().get("totalCents"))
        .longValue();
  }

  private long unitPrice(UUID customer, UUID product) {
    return items(customer).stream()
        .filter(i -> i.get("productId").equals(product.toString()))
        .mapToLong(i -> ((Number) i.get("unitPriceCents")).longValue())
        .findFirst()
        .orElse(-1);
  }
}
