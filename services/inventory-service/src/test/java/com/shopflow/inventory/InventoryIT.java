package com.shopflow.inventory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.shopflow.contracts.catalog.ProductCreated;
import com.shopflow.contracts.inventory.ReservationFailureReason;
import com.shopflow.contracts.inventory.StockReservationFailed;
import com.shopflow.contracts.inventory.StockReserved;
import com.shopflow.contracts.order.CancellationReason;
import com.shopflow.contracts.order.OrderCancelled;
import com.shopflow.contracts.order.OrderCreated;
import com.shopflow.contracts.order.OrderItem;
import com.shopflow.contracts.order.OrderPaid;
import com.shopflow.inventory.application.InventoryService;
import com.shopflow.inventory.domain.Reservation;
import com.shopflow.testsupport.Containers;
import com.shopflow.testsupport.MutableClock;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.subject.TopicRecordNameStrategy;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = "inventory.reservations.expiry-job.enabled=false")
class InventoryIT {

  static final KafkaContainer KAFKA = Containers.kafka();
  static final GenericContainer<?> REGISTRY = Containers.schemaRegistry(KAFKA);
  static final PostgreSQLContainer<?> POSTGRES =
      Containers.postgres("postgres-inventory", "inventory");
  static final GenericContainer<?> DEBEZIUM = Containers.debezium(KAFKA);
  static final MutableClock CLOCK = new MutableClock(Instant.parse("2026-01-01T10:00:00Z"));
  static KafkaProducer<String, Object> producer;
  static KafkaConsumer<String, Object> consumer;
  static final List<ConsumerRecord<String, Object>> stockEvents =
      Collections.synchronizedList(new ArrayList<>());
  static boolean connectorRegistered;

  static {
    Startables.deepStart(KAFKA, REGISTRY, POSTGRES, DEBEZIUM).join();
  }

  @TestConfiguration
  static class ClockConfig {
    @Bean
    @Primary
    Clock testClock() {
      return CLOCK;
    }
  }

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) {
    r.add("DB_URL", POSTGRES::getJdbcUrl);
    r.add("KAFKA_BOOTSTRAP", KAFKA::getBootstrapServers);
    r.add("SCHEMA_REGISTRY_URL", () -> Containers.httpUrl(REGISTRY, 8081));
  }

  @BeforeAll
  static void clients() {
    String registry = Containers.httpUrl(REGISTRY, 8081);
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
                registry,
                "value.subject.name.strategy",
                TopicRecordNameStrategy.class.getName()));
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
                registry,
                "specific.avro.reader",
                true));
    consumer.subscribe(List.of("inventory.stock"));
  }

  @AfterAll
  static void close() {
    producer.close();
    consumer.close();
  }

  @Autowired TestRestTemplate http;
  @Autowired InventoryService inventory;
  @Autowired JdbcTemplate jdbc;

  @BeforeEach
  void connector() throws Exception {
    if (!connectorRegistered) {
      Containers.registerConnector(DEBEZIUM, "inventory-outbox");
      connectorRegistered = true;
    }
  }

  @Test
  void productCreatedIsAppliedOnceEvenIfDeliveredTwice() throws Exception {
    UUID product = UUID.randomUUID();
    var event = productCreated(product, UUID.randomUUID());
    send(event);
    send(event); // mesma mensagem reentregue
    await()
        .atMost(Duration.ofSeconds(30))
        .until(() -> stock(product).getStatusCode().is2xxSuccessful());
    await()
        .during(Duration.ofSeconds(2))
        .until(
            () ->
                jdbc.queryForObject(
                        "select count(*) from processed_message where event_id = ?::uuid",
                        Integer.class,
                        event.getEventId())
                    == 1);
    assertThat(stock(product).getBody()).containsEntry("onHand", 0);
  }

  @Test
  void onlyOwnerCanReplenish() throws Exception {
    UUID seller = UUID.randomUUID();
    UUID product = newProduct(seller);
    assertThat(replenish(UUID.randomUUID(), product, 5).getStatusCode())
        .isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(replenish(seller, product, 5).getBody()).containsEntry("available", 5);
    assertThat(replenish(seller, UUID.randomUUID(), 5).getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void reservationIsAllOrNothingAndIdempotentPerOrder() throws Exception {
    UUID seller = UUID.randomUUID();
    UUID a = stocked(seller, 5);
    UUID b = stocked(seller, 1);

    UUID rejectedOrder = UUID.randomUUID();
    var rejected = inventory.reserve(rejectedOrder, Map.of(a, 2, b, 2));
    assertThat(rejected.getStatus()).isEqualTo(Reservation.Status.REJECTED);
    assertThat(available(a)).isEqualTo(5);

    UUID order = UUID.randomUUID();
    assertThat(inventory.reserve(order, Map.of(a, 2, b, 1)).getStatus())
        .isEqualTo(Reservation.Status.ACTIVE);
    inventory.reserve(order, Map.of(a, 2, b, 1)); // comando repetido
    assertThat(available(a)).isEqualTo(3);
    assertThat(available(b)).isZero();

    var failed = (StockReservationFailed) awaitEvents(rejectedOrder, 1).get(0).value();
    assertThat(failed.getReason()).isEqualTo(ReservationFailureReason.OUT_OF_STOCK);
    assertThat(failed.getProductIds()).containsExactly(b.toString());

    var reserved = awaitEvents(order, 1);
    await().during(Duration.ofSeconds(2)).until(() -> eventsFor(order).size() == 1);
    var ev = (StockReserved) reserved.get(0).value();
    assertThat(ev.getItems()).hasSize(2);
    assertThat(ev.getExpiresAt()).isEqualTo(CLOCK.instant().plus(Duration.ofMinutes(15)));
  }

  @Test
  void concurrentReservationsNeverOversell() throws Exception {
    UUID product = stocked(UUID.randomUUID(), 3);
    List<Callable<Reservation.Status>> attempts = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      attempts.add(() -> inventory.reserve(UUID.randomUUID(), Map.of(product, 1)).getStatus());
    }
    try (var pool = Executors.newFixedThreadPool(10)) {
      var results =
          pool.invokeAll(attempts).stream()
              .map(
                  f -> {
                    try {
                      return f.get();
                    } catch (Exception e) {
                      throw new IllegalStateException(e);
                    }
                  })
              .toList();
      assertThat(results).filteredOn(s -> s == Reservation.Status.ACTIVE).hasSize(3);
      assertThat(results).filteredOn(s -> s == Reservation.Status.REJECTED).hasSize(7);
    }
    assertThat(stock(product).getBody()).containsEntry("reserved", 3).containsEntry("available", 0);
  }

  @Test
  void reservationExpiresAfterTtlWithControlledClock() throws Exception {
    UUID product = stocked(UUID.randomUUID(), 4);
    UUID order = UUID.randomUUID();
    inventory.reserve(order, Map.of(product, 4));

    CLOCK.advance(Duration.ofMinutes(15).minusSeconds(1));
    inventory.expireDue(100);
    assertThat(inventory.reservation(order).getStatus()).isEqualTo(Reservation.Status.ACTIVE);
    assertThat(available(product)).isZero();

    CLOCK.advance(Duration.ofSeconds(1));
    inventory.expireDue(100);
    assertThat(inventory.reservation(order).getStatus()).isEqualTo(Reservation.Status.EXPIRED);
    assertThat(available(product)).isEqualTo(4);

    // cancelamento tardio não mexe mais no estoque
    assertThat(inventory.release(order)).isEqualTo(Reservation.ReleaseOutcome.NOTHING);
    assertThat(available(product)).isEqualTo(4);

    // pagamento tardio com saldo: reserva e baixa de novo
    assertThat(inventory.commit(order)).isEqualTo(InventoryService.CommitOutcome.COMMITTED);
    assertThat(stock(product).getBody()).containsEntry("onHand", 0).containsEntry("reserved", 0);

    assertThat(awaitEvents(order, 3))
        .extracting(r -> eventType(r))
        .containsExactly("StockReserved", "StockReservationExpired", "StockCommitted");
  }

  @Test
  void latePaymentWithoutStockPublishesCommitFailed() throws Exception {
    UUID product = stocked(UUID.randomUUID(), 2);
    UUID late = UUID.randomUUID();
    inventory.reserve(late, Map.of(product, 2));
    CLOCK.advance(Duration.ofMinutes(16));
    inventory.expireDue(100);
    inventory.reserve(UUID.randomUUID(), Map.of(product, 2)); // outro cliente leva o saldo

    assertThat(inventory.commit(late)).isEqualTo(InventoryService.CommitOutcome.FAILED);
    assertThat(stock(product).getBody()).containsEntry("onHand", 2).containsEntry("reserved", 2);
    assertThat(awaitEvents(late, 3))
        .extracting(r -> eventType(r))
        .containsExactly("StockReserved", "StockReservationExpired", "StockCommitFailed");
  }

  @Test
  void orderEventsDriveReserveCommitAndRelease() throws Exception {
    UUID product = stocked(UUID.randomUUID(), 5);
    UUID paid = UUID.randomUUID();
    var created = orderCreated(paid, product, 2);
    send("order.order", paid, created);
    send("order.order", paid, created); // reentrega
    send(
        "order.order",
        paid,
        new OrderPaid(UUID.randomUUID().toString(), Instant.now(), paid.toString()));
    assertThat(awaitEvents(paid, 2))
        .extracting(r -> eventType(r))
        .containsExactly("StockReserved", "StockCommitted");

    UUID cancelled = UUID.randomUUID();
    send("order.order", cancelled, orderCreated(cancelled, product, 1));
    send(
        "order.order",
        cancelled,
        new OrderCancelled(
            UUID.randomUUID().toString(),
            Instant.now(),
            cancelled.toString(),
            CancellationReason.PAYMENT_FAILED,
            null)); // v1: sem customerId
    assertThat(awaitEvents(cancelled, 2))
        .extracting(r -> eventType(r))
        .containsExactly("StockReserved", "StockReservationReleased");

    await().during(Duration.ofSeconds(2)).until(() -> eventsFor(paid).size() == 2);
    assertThat(stock(product).getBody()).containsEntry("onHand", 3).containsEntry("reserved", 0);
  }

  private static OrderCreated orderCreated(UUID order, UUID product, int quantity) {
    return OrderCreated.newBuilder()
        .setEventId(UUID.randomUUID().toString())
        .setOccurredAt(Instant.now())
        .setOrderId(order.toString())
        .setCustomerId(UUID.randomUUID().toString())
        .setItems(List.of(new OrderItem(product.toString(), quantity, 100L)))
        .setTotalCents(100L * quantity)
        .setCurrency("BRL")
        .build();
  }

  private static void send(String topic, UUID key, Object event) throws Exception {
    producer.send(new ProducerRecord<>(topic, key.toString(), event)).get();
  }

  @Test
  void commitThenCancelReturnsStock() throws Exception {
    UUID product = stocked(UUID.randomUUID(), 5);
    UUID paid = UUID.randomUUID();
    inventory.reserve(paid, Map.of(product, 2));
    assertThat(inventory.commit(paid)).isEqualTo(InventoryService.CommitOutcome.COMMITTED);
    assertThat(inventory.commit(paid)).isEqualTo(InventoryService.CommitOutcome.ALREADY_DONE);
    assertThat(stock(product).getBody()).containsEntry("onHand", 3).containsEntry("reserved", 0);
    assertThat(inventory.release(paid)).isEqualTo(Reservation.ReleaseOutcome.RETURNED);
    assertThat(stock(product).getBody()).containsEntry("onHand", 5);

    UUID cancelled = UUID.randomUUID();
    inventory.reserve(cancelled, Map.of(product, 1));
    assertThat(inventory.release(cancelled)).isEqualTo(Reservation.ReleaseOutcome.RELEASED);
    assertThat(inventory.release(cancelled)).isEqualTo(Reservation.ReleaseOutcome.NOTHING);
    assertThat(available(product)).isEqualTo(5);

    assertThat(awaitEvents(paid, 3))
        .extracting(r -> eventType(r))
        .containsExactly("StockReserved", "StockCommitted", "StockReturned");
    assertThat(awaitEvents(cancelled, 2))
        .extracting(r -> eventType(r))
        .containsExactly("StockReserved", "StockReservationReleased");
  }

  @Test
  @SuppressWarnings("unchecked")
  void availabilityEndpoint() throws Exception {
    UUID a = stocked(UUID.randomUUID(), 7);
    UUID unknown = UUID.randomUUID();
    Map<String, Object> body =
        http.getForObject("/availability?productIds={a},{u}", Map.class, a, unknown);
    assertThat((List<Map<String, Object>>) body.get("items"))
        .containsExactly(Map.of("productId", a.toString(), "available", 7));
    assertThat(http.getForEntity("/availability?productIds=", String.class).getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
  }

  // ---------- helpers ----------

  private static ProductCreated productCreated(UUID product, UUID seller) {
    return ProductCreated.newBuilder()
        .setEventId(UUID.randomUUID().toString())
        .setOccurredAt(Instant.now())
        .setProductId(product.toString())
        .setVersion(0)
        .setSellerId(seller.toString())
        .setSku("SKU")
        .setName("Produto")
        .setDescription(null)
        .setCategoryId("c")
        .setCategoryName("Cat")
        .setPriceCents(100)
        .setCurrency("BRL")
        .build();
  }

  private static void send(ProductCreated event) throws Exception {
    producer.send(new ProducerRecord<>("catalog.product", event.getProductId(), event)).get();
  }

  private UUID newProduct(UUID seller) throws Exception {
    UUID product = UUID.randomUUID();
    send(productCreated(product, seller));
    await()
        .atMost(Duration.ofSeconds(30))
        .until(() -> stock(product).getStatusCode().is2xxSuccessful());
    return product;
  }

  private UUID stocked(UUID seller, int quantity) throws Exception {
    UUID product = newProduct(seller);
    replenish(seller, product, quantity);
    return product;
  }

  @SuppressWarnings("rawtypes")
  private org.springframework.http.ResponseEntity<Map> stock(UUID product) {
    return http.getForEntity("/stock/{id}", Map.class, product);
  }

  private int available(UUID product) {
    return ((Number) stock(product).getBody().get("available")).intValue();
  }

  @SuppressWarnings("rawtypes")
  private org.springframework.http.ResponseEntity<Map> replenish(UUID seller, UUID product, int q) {
    var headers = new HttpHeaders();
    headers.set("X-Seller-Id", seller.toString());
    return http.exchange(
        "/stock/{id}/replenish",
        HttpMethod.POST,
        new HttpEntity<>(Map.of("quantity", q), headers),
        Map.class,
        product);
  }

  private static String eventType(ConsumerRecord<String, Object> r) {
    return new String(r.headers().lastHeader("eventType").value(), StandardCharsets.UTF_8);
  }

  private static synchronized List<ConsumerRecord<String, Object>> eventsFor(UUID order) {
    consumer.poll(Duration.ofMillis(300)).forEach(stockEvents::add);
    return stockEvents.stream().filter(r -> r.key().equals(order.toString())).toList();
  }

  private static List<ConsumerRecord<String, Object>> awaitEvents(UUID order, int count) {
    await().atMost(Duration.ofSeconds(60)).until(() -> eventsFor(order).size() >= count);
    return eventsFor(order);
  }
}
