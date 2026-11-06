package com.shopflow.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.shopflow.contracts.inventory.ReservedItem;
import com.shopflow.contracts.inventory.StockReserved;
import com.shopflow.order.application.ReconciliationJob;
import com.shopflow.testsupport.Containers;
import com.shopflow.testsupport.EventLog;
import com.shopflow.testsupport.HttpStub;
import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.model.ToxicDirection;
import io.github.resilience4j.bulkhead.BulkheadRegistry;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.producer.KafkaProducer;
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
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.ToxiproxyContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;

/**
 * Falhas injetadas com Toxiproxy entre o order-service e suas dependências síncronas (inventory e
 * payment, aqui stubs HTTP). Prova: pedido nunca falha por causa da pré-checagem, o circuito abre e
 * passa a responder na hora, o bulkhead limita a concorrência e tudo se recupera sozinho.
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "resilience4j.circuitbreaker.configs.default.wait-duration-in-open-state=2s",
      "resilience4j.bulkhead.instances.inventory.max-concurrent-calls=2",
      "resilience4j.bulkhead.instances.inventory.max-wait-duration=0",
      "order.reconciliation.interval=PT1H", // o teste dispara o job
      "order.reconciliation.stuck-after=PT0S",
      "order.history.enabled=false" // projeção CQRS coberta em OrderSagaIT
    })
class OrderResilienceIT {

  static final HttpStub STUB = HttpStub.start();
  static final KafkaContainer KAFKA = Containers.kafka();
  static final GenericContainer<?> REGISTRY = Containers.schemaRegistry(KAFKA);
  static final PostgreSQLContainer<?> POSTGRES = Containers.postgres("postgres-order", "orders");
  static final ToxiproxyContainer TOXIPROXY;
  static final Proxy INVENTORY;
  static final Proxy PAYMENT;

  /** produtos com pouco estoque no stub; os demais têm 1000 */
  static final Set<String> SCARCE = ConcurrentHashMap.newKeySet();

  static final Map<String, String> PAYMENTS = new ConcurrentHashMap<>();

  static {
    org.testcontainers.Testcontainers.exposeHostPorts(STUB.port());
    TOXIPROXY = Containers.toxiproxy();
    Startables.deepStart(KAFKA, REGISTRY, POSTGRES, TOXIPROXY).join();
    try {
      INVENTORY = Containers.proxyToHost(TOXIPROXY, "inventory", 8666, STUB.port());
      PAYMENT = Containers.proxyToHost(TOXIPROXY, "payment", 8667, STUB.port());
    } catch (java.io.IOException e) {
      throw new IllegalStateException(e);
    }
    STUB.on(
        "GET",
        "/availability",
        req -> {
          String items =
              java.util.Arrays.stream(req.query().split("&"))
                  .map(kv -> kv.substring(kv.indexOf('=') + 1))
                  .map(
                      id ->
                          "{\"productId\":\"%s\",\"available\":%d}"
                              .formatted(id, SCARCE.contains(id) ? 0 : 1000))
                  .collect(java.util.stream.Collectors.joining(","));
          return HttpStub.Response.json(200, "{\"items\":[" + items + "]}");
        });
    STUB.on(
        "GET",
        "/payments/",
        req -> {
          String id = req.path().substring("/payments/".length());
          String status = PAYMENTS.get(id);
          return status == null
              ? HttpStub.Response.json(404, "{}")
              : HttpStub.Response.json(
                  200, "{\"orderId\":\"%s\",\"status\":\"%s\"}".formatted(id, status));
        });
  }

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) {
    r.add("DB_URL", POSTGRES::getJdbcUrl);
    r.add("KAFKA_BOOTSTRAP", KAFKA::getBootstrapServers);
    r.add("SCHEMA_REGISTRY_URL", () -> Containers.httpUrl(REGISTRY, 8081));
    r.add(
        "INVENTORY_URL",
        () -> "http://" + TOXIPROXY.getHost() + ":" + TOXIPROXY.getMappedPort(8666));
    r.add(
        "PAYMENT_URL", () -> "http://" + TOXIPROXY.getHost() + ":" + TOXIPROXY.getMappedPort(8667));
  }

  @AfterAll
  static void stop() {
    STUB.close();
  }

  @Autowired TestRestTemplate http;
  @Autowired CircuitBreakerRegistry breakers;
  @Autowired BulkheadRegistry bulkheads;
  @Autowired ReconciliationJob reconciliation;

  @BeforeEach
  void reset() throws Exception {
    for (var toxic : INVENTORY.toxics().getAll()) {
      toxic.remove();
    }
    INVENTORY.enable();
    PAYMENT.enable();
    breakers.getAllCircuitBreakers().forEach(CircuitBreaker::reset);
  }

  @Test
  void slowInventoryNeverBlocksOrdersAndCircuitOpensThenRecovers() throws Exception {
    INVENTORY.toxics().latency("slow", ToxicDirection.DOWNSTREAM, 3_000);

    for (int i = 0; i < 3; i++) { // 2 tentativas por pedido, todas estouram o timeout de 1 s
      assertThat(place(UUID.randomUUID()).getStatusCode()).isEqualTo(HttpStatus.CREATED);
    }
    assertThat(breakers.circuitBreaker("inventory").getState())
        .isEqualTo(CircuitBreaker.State.OPEN);

    long start = System.nanoTime();
    assertThat(place(UUID.randomUUID()).getStatusCode()).isEqualTo(HttpStatus.CREATED);
    assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofMillis(500));

    // recuperação: sem latência, depois do tempo em OPEN, as chamadas de teste em HALF_OPEN fecham
    INVENTORY.toxics().get("slow").remove();
    UUID scarce = UUID.randomUUID();
    SCARCE.add(scarce.toString());
    await()
        .atMost(Duration.ofSeconds(10))
        .until(() -> place(scarce).getStatusCode() == HttpStatus.CONFLICT); // pré-checagem de volta
    await()
        .atMost(Duration.ofSeconds(5))
        .until(
            () -> {
              place(scarce);
              return breakers.circuitBreaker("inventory").getState() == CircuitBreaker.State.CLOSED;
            });
  }

  @Test
  void inventoryDownDegradesToAcceptingOrders() throws Exception {
    INVENTORY.disable(); // conexão recusada
    UUID scarce = UUID.randomUUID();
    SCARCE.add(scarce.toString());
    // com o inventory fora, nem o produto sem estoque é recusado: a saga decide depois
    for (int i = 0; i < 4; i++) {
      assertThat(place(scarce).getStatusCode()).isEqualTo(HttpStatus.CREATED);
    }
    assertThat(breakers.circuitBreaker("inventory").getState())
        .isEqualTo(CircuitBreaker.State.OPEN);
  }

  @Test
  void bulkheadCapsConcurrentPrechecks() throws Exception {
    INVENTORY
        .toxics()
        .latency("busy", ToxicDirection.DOWNSTREAM, 600); // lento, mas dentro do timeout
    var rejected = new AtomicInteger();
    bulkheads
        .bulkhead("inventory")
        .getEventPublisher()
        .onCallRejected(e -> rejected.incrementAndGet());

    List<Callable<HttpStatus>> calls = new ArrayList<>();
    for (int i = 0; i < 8; i++) {
      calls.add(() -> (HttpStatus) place(UUID.randomUUID()).getStatusCode());
    }
    try (var pool = Executors.newFixedThreadPool(8)) {
      for (var f : pool.invokeAll(calls)) {
        assertThat(f.get())
            .isEqualTo(HttpStatus.CREATED); // rejeitados no bulkhead degradam, não falham
      }
    }
    assertThat(rejected.get()).isPositive();
  }

  @Test
  @SuppressWarnings("unchecked")
  void reconciliationAppliesPaymentStatusWhenEventsAreLate() throws Exception {
    UUID order = UUID.fromString((String) place(UUID.randomUUID()).getBody().get("id"));
    try (KafkaProducer<String, Object> producer =
        EventLog.avroProducer(KAFKA.getBootstrapServers(), Containers.httpUrl(REGISTRY, 8081))) {
      EventLog.send(
          producer,
          "inventory.stock",
          order,
          new StockReserved(
              UUID.randomUUID().toString(),
              Instant.now(),
              order.toString(),
              List.<ReservedItem>of(),
              Instant.now().plusSeconds(900)));
    }
    await().atMost(Duration.ofSeconds(30)).until(() -> "RESERVED".equals(status(order)));

    // payment já cobrou, mas o PaymentCompleted ainda não chegou (Debezium/Kafka atrasados)
    PAYMENTS.put(order.toString(), "COMPLETED");
    PAYMENT.disable();
    reconciliation.run(); // payment fora: adia sem lançar
    assertThat(status(order)).isEqualTo("RESERVED");

    PAYMENT.enable();
    breakers.circuitBreaker("payment").reset();
    reconciliation.run();
    assertThat(status(order)).isEqualTo("PAID");
    reconciliation.run(); // idempotente
    assertThat(status(order)).isEqualTo("PAID");
  }

  // ---------- helpers ----------

  @SuppressWarnings("rawtypes")
  private ResponseEntity<Map> place(UUID product) {
    var headers = new HttpHeaders();
    headers.set("X-Customer-Id", UUID.randomUUID().toString());
    var body =
        Map.of(
            "items",
            List.of(
                Map.of(
                    "productId", product, "name", "Item", "quantity", 1, "unitPriceCents", 1000)));
    return http.exchange("/orders", HttpMethod.POST, new HttpEntity<>(body, headers), Map.class);
  }

  @SuppressWarnings("unchecked")
  private String status(UUID order) {
    return (String) http.getForObject("/admin/orders/{id}", Map.class, order).get("status");
  }
}
