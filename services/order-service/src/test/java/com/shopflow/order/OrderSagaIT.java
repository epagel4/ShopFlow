package com.shopflow.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.shopflow.contracts.inventory.ReservationFailureReason;
import com.shopflow.contracts.inventory.ReservedItem;
import com.shopflow.contracts.inventory.StockCommitFailed;
import com.shopflow.contracts.inventory.StockCommitted;
import com.shopflow.contracts.inventory.StockReservationExpired;
import com.shopflow.contracts.inventory.StockReservationFailed;
import com.shopflow.contracts.inventory.StockReserved;
import com.shopflow.contracts.order.OrderCancelled;
import com.shopflow.contracts.order.OrderCreated;
import com.shopflow.contracts.order.OrderPaid;
import com.shopflow.contracts.order.OrderReserved;
import com.shopflow.contracts.order.RefundRequested;
import com.shopflow.contracts.payment.PaymentCompleted;
import com.shopflow.contracts.payment.PaymentFailed;
import com.shopflow.contracts.payment.PaymentRefunded;
import com.shopflow.testsupport.Containers;
import com.shopflow.testsupport.EventLog;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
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
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;

/**
 * Saga do ponto de vista do order-service: os eventos de inventory e payment são injetados no Kafka
 * e verificamos estado e eventos publicados via outbox + Debezium.
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = "order.reconciliation.enabled=false")
class OrderSagaIT {

  static final KafkaContainer KAFKA = Containers.kafka();
  static final GenericContainer<?> REGISTRY = Containers.schemaRegistry(KAFKA);
  static final PostgreSQLContainer<?> POSTGRES = Containers.postgres("postgres-order", "orders");
  static final GenericContainer<?> DEBEZIUM = Containers.debezium(KAFKA);
  static final MongoDBContainer MONGO = Containers.mongo();

  /** Stub do GET /availability do inventory. */
  static final Map<String, Integer> STOCK = new ConcurrentHashMap<>();

  static final AtomicBoolean INVENTORY_DOWN = new AtomicBoolean();
  static HttpServer inventory;
  static KafkaProducer<String, Object> producer;
  static EventLog events;
  static boolean connectorRegistered;

  static {
    Startables.deepStart(KAFKA, REGISTRY, POSTGRES, DEBEZIUM, MONGO).join();
    try {
      inventory = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
      inventory.createContext(
          "/availability",
          ex -> {
            String query = ex.getRequestURI().getQuery();
            String items =
                java.util.Arrays.stream(query.split("&"))
                    .map(kv -> kv.substring(kv.indexOf('=') + 1))
                    .filter(STOCK::containsKey)
                    .map(
                        id ->
                            "{\"productId\":\"%s\",\"available\":%d}".formatted(id, STOCK.get(id)))
                    .collect(Collectors.joining(","));
            byte[] body = ("{\"items\":[" + items + "]}").getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(INVENTORY_DOWN.get() ? 503 : 200, body.length);
            ex.getResponseBody().write(body);
            ex.close();
          });
      inventory.start();
    } catch (java.io.IOException e) {
      throw new IllegalStateException(e);
    }
  }

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) {
    r.add("DB_URL", POSTGRES::getJdbcUrl);
    r.add("MONGO_URI", () -> MONGO.getReplicaSetUrl("orders"));
    r.add("KAFKA_BOOTSTRAP", KAFKA::getBootstrapServers);
    r.add("SCHEMA_REGISTRY_URL", () -> Containers.httpUrl(REGISTRY, 8081));
    r.add("INVENTORY_URL", () -> "http://localhost:" + inventory.getAddress().getPort());
  }

  @BeforeAll
  static void clients() {
    String registry = Containers.httpUrl(REGISTRY, 8081);
    producer = EventLog.avroProducer(KAFKA.getBootstrapServers(), registry);
    events = new EventLog(KAFKA.getBootstrapServers(), registry, "order.order");
  }

  @AfterAll
  static void close() {
    producer.close();
    events.close();
    inventory.stop(0);
  }

  @Autowired TestRestTemplate http;

  @BeforeEach
  void setUp() throws Exception {
    INVENTORY_DOWN.set(false);
    if (!connectorRegistered) {
      Containers.registerConnector(DEBEZIUM, "order-outbox");
      connectorRegistered = true;
    }
  }

  @Test
  void happyPathUntilDelivered() {
    UUID customer = UUID.randomUUID();
    UUID order = place(customer, 2, 1500);
    var created = awaitEvents(order, "OrderCreated");
    assertThat(events.last(order, OrderCreated.class).getTotalCents()).isEqualTo(3000);

    sendStock(order, reserved(order));
    awaitStatus(order, "RESERVED");
    assertThat(awaitEvents(order, "OrderCreated", "OrderReserved")).isNotNull();
    assertThat(events.last(order, OrderReserved.class).getAmountCents()).isEqualTo(3000);

    sendPayment(order, completed(order, 3000));
    sendStock(order, new StockCommitted(id(), Instant.now(), order.toString())); // informativo
    awaitStatus(order, "PAID");

    assertThat(admin(order, "ship").getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(admin(order, "deliver").getBody()).containsEntry("status", "DELIVERED");
    assertThat(
            awaitEvents(
                order,
                "OrderCreated",
                "OrderReserved",
                "OrderPaid",
                "OrderShipped",
                "OrderDelivered"))
        .isNotNull();
    assertThat(created).isNotNull();

    // lado de leitura (CQRS): a projeção no Mongo chega ao mesmo estado, com a timeline completa
    var history = awaitHistory(customer, order, "DELIVERED");
    assertThat(history)
        .containsEntry("paymentStatus", "COMPLETED")
        .containsEntry("totalCents", 3000);
    assertThat(timeline(history))
        .containsExactly(
            "OrderCreated",
            "OrderReserved",
            "PaymentCompleted",
            "OrderPaid",
            "OrderShipped",
            "OrderDelivered");
    assertThat(history(UUID.randomUUID())).isEmpty(); // outro cliente não vê o pedido

    // evento antigo que chega tarde (ex.: replay da DLT): entra na timeline, não regride o status
    EventLog.send(
        producer,
        "order.order",
        order,
        new OrderPaid(id(), Instant.now().minusSeconds(60), order.toString()));
    await()
        .atMost(Duration.ofSeconds(30))
        .until(() -> timeline(awaitHistory(customer, order, "DELIVERED")).size() == 7);
    await()
        .during(Duration.ofSeconds(2))
        .until(() -> "DELIVERED".equals(awaitHistory(customer, order, "DELIVERED").get("status")));
  }

  @Test
  void outOfStockCancelsOrder() {
    UUID order = place(UUID.randomUUID(), 1, 1000);
    sendStock(
        order,
        new StockReservationFailed(
            id(),
            Instant.now(),
            order.toString(),
            ReservationFailureReason.OUT_OF_STOCK,
            List.of()));
    awaitStatus(order, "CANCELLED");
    assertThat(view(order)).containsEntry("cancelReason", "OUT_OF_STOCK");
    awaitEvents(order, "OrderCreated", "OrderCancelled");
  }

  @Test
  void paymentFailureCompensatesWithCancellation() {
    UUID customer = UUID.randomUUID();
    UUID order = place(customer, 1, 1000);
    sendStock(order, reserved(order));
    awaitStatus(order, "RESERVED");
    sendPayment(order, new PaymentFailed(id(), Instant.now(), order.toString(), id(), "recusado"));
    awaitStatus(order, "CANCELLED");
    assertThat(view(order)).containsEntry("cancelReason", "PAYMENT_FAILED");
    awaitEvents(order, "OrderCreated", "OrderReserved", "OrderCancelled");
    // v2 do schema: o cancelamento já leva o cliente
    assertThat(events.last(order, OrderCancelled.class).getCustomerId())
        .isEqualTo(customer.toString());
    assertThat(awaitHistory(customer, order, "CANCELLED"))
        .containsEntry("cancelReason", "PAYMENT_FAILED")
        .containsEntry("paymentStatus", "FAILED");
  }

  @Test
  void paymentArrivingAfterExpiryIsRefunded() {
    UUID customer = UUID.randomUUID();
    UUID order = place(customer, 1, 1000);
    sendStock(order, reserved(order));
    sendStock(order, new StockReservationExpired(id(), Instant.now(), order.toString()));
    awaitStatus(order, "CANCELLED");
    sendPayment(order, completed(order, 1000));
    awaitEvents(order, "OrderCreated", "OrderReserved", "OrderCancelled", "RefundRequested");
    sendPayment(order, new PaymentRefunded(id(), Instant.now(), order.toString(), id(), 1000L));
    await()
        .atMost(Duration.ofSeconds(30))
        .until(() -> "REFUNDED".equals(view(order).get("paymentStatus")));
    assertThat(view(order)).containsEntry("cancelReason", "RESERVATION_EXPIRED");

    // histórico: estorno concluído; um RefundRequested atrasado não volta o pagamento para trás
    awaitHistory(customer, order, "CANCELLED");
    await()
        .atMost(Duration.ofSeconds(30))
        .until(
            () ->
                "REFUNDED".equals(awaitHistory(customer, order, "CANCELLED").get("paymentStatus")));
    EventLog.send(
        producer,
        "order.order",
        order,
        new RefundRequested(id(), Instant.now().minusSeconds(60), order.toString(), 1000L));
    await()
        .atMost(Duration.ofSeconds(30))
        .until(
            () ->
                timeline(awaitHistory(customer, order, "CANCELLED")).stream()
                        .filter("RefundRequested"::equals)
                        .count()
                    == 2);
    assertThat(awaitHistory(customer, order, "CANCELLED"))
        .containsEntry("paymentStatus", "REFUNDED");
  }

  @Test
  void paidOrderThatLostItsStockIsCancelledAndRefunded() {
    UUID order = place(UUID.randomUUID(), 1, 1000);
    sendStock(order, reserved(order));
    sendPayment(order, completed(order, 1000));
    awaitStatus(order, "PAID");
    sendStock(order, new StockCommitFailed(id(), Instant.now(), order.toString(), List.of()));
    awaitEvents(
        order, "OrderCreated", "OrderReserved", "OrderPaid", "OrderCancelled", "RefundRequested");
    assertThat(view(order)).containsEntry("cancelReason", "STOCK_UNAVAILABLE");
  }

  @Test
  void duplicateEventsDoNotDuplicateEffects() {
    UUID customer = UUID.randomUUID();
    UUID order = place(customer, 1, 1000);
    var event = reserved(order);
    sendStock(order, event);
    sendStock(order, event); // mesma mensagem reentregue
    sendStock(order, reserved(order)); // outra mensagem, mesmo fato
    var payment = completed(order, 1000);
    sendPayment(order, payment);
    sendPayment(order, payment);
    awaitStatus(order, "PAID");
    await().during(Duration.ofSeconds(3)).until(() -> events.typesFor(order).size() == 3);
    assertThat(events.typesFor(order))
        .containsExactly("OrderCreated", "OrderReserved", "OrderPaid");

    // a projeção também recebeu o PaymentCompleted duas vezes e aplicou uma
    var history = awaitHistory(customer, order, "PAID");
    await()
        .during(Duration.ofSeconds(2))
        .until(() -> timeline(history(customer).get(0)).size() == 4);
    // ordem da timeline = occurredAt; aqui o pagamento foi emitido antes do OrderReserved
    assertThat(timeline(history))
        .containsExactlyInAnyOrder(
            "OrderCreated", "OrderReserved", "PaymentCompleted", "OrderPaid");
  }

  @Test
  void customerCancelAfterPaymentRequestsRefundAndBlocksShipping() {
    UUID customer = UUID.randomUUID();
    UUID order = place(customer, 1, 1000);
    sendStock(order, reserved(order));
    sendPayment(order, completed(order, 1000));
    awaitStatus(order, "PAID");

    assertThat(
            call(HttpMethod.POST, "/orders/" + order + "/cancel", UUID.randomUUID(), null)
                .getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND); // outro cliente
    assertThat(call(HttpMethod.POST, "/orders/" + order + "/cancel", customer, null).getBody())
        .containsEntry("status", "CANCELLED")
        .containsEntry("paymentStatus", "REFUND_REQUESTED");
    assertThat(admin(order, "ship").getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    awaitEvents(
        order, "OrderCreated", "OrderReserved", "OrderPaid", "OrderCancelled", "RefundRequested");
  }

  @Test
  void availabilityPrecheckRejectsOnlyWhenInventoryAnswers() {
    UUID product = UUID.randomUUID();
    STOCK.put(product.toString(), 1);
    assertThat(placeRaw(UUID.randomUUID(), product, 2, null).getStatusCode())
        .isEqualTo(HttpStatus.CONFLICT);

    INVENTORY_DOWN.set(true); // degradação: sem resposta, aceita e deixa a saga decidir
    assertThat(placeRaw(UUID.randomUUID(), product, 2, null).getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
  }

  @Test
  void idempotencyKeyReturnsSameOrder() {
    UUID customer = UUID.randomUUID();
    UUID product = UUID.randomUUID();
    STOCK.put(product.toString(), 5);
    String key = "checkout-" + UUID.randomUUID();
    var first = placeRaw(customer, product, 1, key);
    var second = placeRaw(customer, product, 1, key);
    assertThat(second.getBody().get("id")).isEqualTo(first.getBody().get("id"));
    assertThat(placeRaw(UUID.randomUUID(), product, 1, key).getStatusCode())
        .isEqualTo(HttpStatus.CONFLICT);
  }

  // ---------- helpers ----------

  private static String id() {
    return UUID.randomUUID().toString();
  }

  private static StockReserved reserved(UUID order) {
    return new StockReserved(
        id(),
        Instant.now(),
        order.toString(),
        List.<ReservedItem>of(),
        Instant.now().plusSeconds(900));
  }

  private static PaymentCompleted completed(UUID order, long amount) {
    return new PaymentCompleted(id(), Instant.now(), order.toString(), id(), amount);
  }

  private static void sendStock(UUID order, Object event) {
    EventLog.send(producer, "inventory.stock", order, event);
  }

  private static void sendPayment(UUID order, Object event) {
    EventLog.send(producer, "payment.payment", order, event);
  }

  private UUID place(UUID customer, int quantity, long price) {
    UUID product = UUID.randomUUID();
    STOCK.put(product.toString(), 100);
    var body =
        Map.of(
            "items",
            List.of(
                Map.of(
                    "productId",
                    product,
                    "name",
                    "Item",
                    "quantity",
                    quantity,
                    "unitPriceCents",
                    price)));
    var resp = call(HttpMethod.POST, "/orders", customer, body);
    assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    return UUID.fromString(String.valueOf(resp.getBody().get("id")));
  }

  @SuppressWarnings("rawtypes")
  private ResponseEntity<Map> placeRaw(UUID customer, UUID product, int quantity, String key) {
    var headers = new HttpHeaders();
    headers.set("X-Customer-Id", customer.toString());
    if (key != null) {
      headers.set("Idempotency-Key", key);
    }
    var body =
        Map.of(
            "items",
            List.of(
                Map.of(
                    "productId",
                    product,
                    "name",
                    "Item",
                    "quantity",
                    quantity,
                    "unitPriceCents",
                    100)));
    return http.exchange("/orders", HttpMethod.POST, new HttpEntity<>(body, headers), Map.class);
  }

  @SuppressWarnings("rawtypes")
  private ResponseEntity<Map> call(HttpMethod method, String path, UUID customer, Object body) {
    var headers = new HttpHeaders();
    headers.set("X-Customer-Id", customer.toString());
    return http.exchange(path, method, new HttpEntity<>(body, headers), Map.class);
  }

  @SuppressWarnings("rawtypes")
  private ResponseEntity<Map> admin(UUID order, String action) {
    return http.postForEntity("/admin/orders/{id}/" + action, null, Map.class, order);
  }

  @SuppressWarnings("unchecked")
  private Map<String, Object> view(UUID order) {
    return http.getForObject("/admin/orders/{id}", Map.class, order);
  }

  @SuppressWarnings("unchecked")
  private List<Map<String, Object>> history(UUID customer) {
    var headers = new HttpHeaders();
    headers.set("X-Customer-Id", customer.toString());
    return http.exchange("/orders", HttpMethod.GET, new HttpEntity<>(headers), List.class)
        .getBody();
  }

  private Map<String, Object> awaitHistory(UUID customer, UUID order, String status) {
    await()
        .atMost(Duration.ofSeconds(60))
        .until(
            () ->
                history(customer).stream()
                    .anyMatch(
                        h ->
                            order.toString().equals(h.get("orderId"))
                                && status.equals(h.get("status"))));
    return history(customer).stream()
        .filter(h -> order.toString().equals(h.get("orderId")))
        .findFirst()
        .orElseThrow();
  }

  @SuppressWarnings("unchecked")
  private static List<String> timeline(Map<String, Object> history) {
    return ((List<Map<String, Object>>) history.get("timeline"))
        .stream().map(e -> (String) e.get("type")).toList();
  }

  private void awaitStatus(UUID order, String status) {
    await().atMost(Duration.ofSeconds(30)).until(() -> status.equals(view(order).get("status")));
  }

  /** Espera que a sequência de eventos publicados para o pedido seja exatamente a esperada. */
  private List<String> awaitEvents(UUID order, String... types) {
    var expected = List.of(types);
    await().atMost(Duration.ofSeconds(60)).until(() -> events.typesFor(order).equals(expected));
    return events.typesFor(order);
  }
}
