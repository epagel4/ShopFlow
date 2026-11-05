package com.shopflow.cart;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.shopflow.testsupport.Containers;
import com.shopflow.testsupport.HttpStub;
import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.model.ToxicDirection;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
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
import org.testcontainers.containers.ToxiproxyContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;

/**
 * Catálogo e order atrás do Toxiproxy. Prova: com o catálogo fora, o carrinho continua legível e a
 * escrita falha rápido (circuito aberto) em vez de pendurar; o checkout retenta uma falha
 * transitória do order com a mesma Idempotency-Key.
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = "resilience4j.circuitbreaker.configs.default.wait-duration-in-open-state=2s")
class CartResilienceIT {

  static final HttpStub STUB = HttpStub.start();
  static final KafkaContainer KAFKA = Containers.kafka();
  static final GenericContainer<?> REGISTRY = Containers.schemaRegistry(KAFKA);
  static final GenericContainer<?> REDIS = Containers.redis();
  static final ToxiproxyContainer TOXIPROXY;
  static final Proxy CATALOG;
  static final Proxy ORDER;
  static final AtomicInteger ORDER_FAILURES_LEFT = new AtomicInteger();

  static {
    org.testcontainers.Testcontainers.exposeHostPorts(STUB.port());
    TOXIPROXY = Containers.toxiproxy();
    Startables.deepStart(KAFKA, REGISTRY, REDIS, TOXIPROXY).join();
    try {
      CATALOG = Containers.proxyToHost(TOXIPROXY, "catalog", 8666, STUB.port());
      ORDER = Containers.proxyToHost(TOXIPROXY, "order", 8667, STUB.port());
    } catch (java.io.IOException e) {
      throw new IllegalStateException(e);
    }
    STUB.on(
        "GET",
        "/products/",
        req -> {
          String id = req.path().substring("/products/".length());
          return HttpStub.Response.json(
              200,
              "{\"id\":\"%s\",\"name\":\"Item\",\"priceCents\":1000,\"status\":\"ACTIVE\",\"version\":0}"
                  .formatted(id));
        });
    STUB.on(
        "POST",
        "/orders",
        req ->
            ORDER_FAILURES_LEFT.getAndDecrement() > 0
                ? HttpStub.Response.json(503, "{}")
                : HttpStub.Response.json(
                    201,
                    "{\"id\":\"%s\",\"status\":\"CREATED\",\"totalCents\":1000}"
                        .formatted(UUID.randomUUID())));
  }

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) {
    r.add("KAFKA_BOOTSTRAP", KAFKA::getBootstrapServers);
    r.add("SCHEMA_REGISTRY_URL", () -> Containers.httpUrl(REGISTRY, 8081));
    r.add("REDIS_HOST", REDIS::getHost);
    r.add("REDIS_PORT", () -> REDIS.getMappedPort(6379));
    r.add(
        "CATALOG_URL", () -> "http://" + TOXIPROXY.getHost() + ":" + TOXIPROXY.getMappedPort(8666));
    r.add("ORDER_URL", () -> "http://" + TOXIPROXY.getHost() + ":" + TOXIPROXY.getMappedPort(8667));
  }

  @AfterAll
  static void stop() {
    STUB.close();
  }

  @Autowired TestRestTemplate http;
  @Autowired CircuitBreakerRegistry breakers;

  @BeforeEach
  void reset() throws Exception {
    for (var toxic : CATALOG.toxics().getAll()) {
      toxic.remove();
    }
    CATALOG.enable();
    ORDER.enable();
    ORDER_FAILURES_LEFT.set(0);
    breakers.getAllCircuitBreakers().forEach(CircuitBreaker::reset);
  }

  @Test
  void catalogOutageKeepsCartReadableAndFailsFastThenRecovers() throws Exception {
    UUID customer = UUID.randomUUID();
    assertThat(put(customer, UUID.randomUUID()).getStatusCode()).isEqualTo(HttpStatus.OK);

    CATALOG.disable();
    for (int i = 0; i < 3; i++) {
      assertThat(put(customer, UUID.randomUUID()).getStatusCode())
          .isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    }
    assertThat(breakers.circuitBreaker("catalog").getState()).isEqualTo(CircuitBreaker.State.OPEN);

    long start = System.nanoTime();
    assertThat(put(customer, UUID.randomUUID()).getStatusCode())
        .isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofMillis(300));

    // leitura não depende do catálogo
    var cart = call(HttpMethod.GET, "/cart", customer);
    assertThat(cart.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(cart.getBody().get("totalCents")).isEqualTo(1000);

    CATALOG.enable();
    await()
        .atMost(Duration.ofSeconds(10))
        .until(() -> put(customer, UUID.randomUUID()).getStatusCode() == HttpStatus.OK);
  }

  @Test
  void slowCatalogIsCutByTimeout() throws Exception {
    CATALOG.toxics().latency("slow", ToxicDirection.DOWNSTREAM, 5_000);
    long start = System.nanoTime();
    assertThat(put(UUID.randomUUID(), UUID.randomUUID()).getStatusCode())
        .isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    // 2 tentativas × timeout de 2 s + backoff, longe dos 5 s × 2 sem timeout
    assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofMillis(4_800));
  }

  @Test
  void checkoutRetriesTransientOrderFailureWithSameIdempotencyKey() {
    UUID customer = UUID.randomUUID();
    put(customer, UUID.randomUUID());
    ORDER_FAILURES_LEFT.set(1); // primeira tentativa: 503
    int before = STUB.requests.size();

    var resp = call(HttpMethod.POST, "/cart/checkout", customer);
    assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.CREATED);

    var attempts =
        STUB.requests.subList(before, STUB.requests.size()).stream()
            .filter(r -> r.path().equals("/orders"))
            .toList();
    assertThat(attempts).hasSize(2);
    assertThat(attempts.get(0).header("Idempotency-Key"))
        .isNotBlank()
        .isEqualTo(attempts.get(1).header("Idempotency-Key"));
  }

  // ---------- helpers ----------

  @SuppressWarnings("rawtypes")
  private ResponseEntity<Map> put(UUID customer, UUID product) {
    var headers = new HttpHeaders();
    headers.set("X-Customer-Id", customer.toString());
    return http.exchange(
        "/cart/items/" + product,
        HttpMethod.PUT,
        new HttpEntity<>(Map.of("quantity", 1), headers),
        Map.class);
  }

  @SuppressWarnings("rawtypes")
  private ResponseEntity<Map> call(HttpMethod method, String path, UUID customer) {
    var headers = new HttpHeaders();
    headers.set("X-Customer-Id", customer.toString());
    return http.exchange(path, method, new HttpEntity<>(null, headers), Map.class);
  }
}
