package com.shopflow.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.shopflow.contracts.order.OrderReserved;
import com.shopflow.contracts.order.RefundRequested;
import com.shopflow.contracts.payment.PaymentFailed;
import com.shopflow.testsupport.Containers;
import com.shopflow.testsupport.EventLog;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "shopflow.kafka.retry.attempts=2",
      "shopflow.kafka.retry.initial-interval-ms=100"
    })
class PaymentIT {

  static final KafkaContainer KAFKA = Containers.kafka();
  static final GenericContainer<?> REGISTRY = Containers.schemaRegistry(KAFKA);
  static final PostgreSQLContainer<?> POSTGRES = Containers.postgres("postgres-payment", "payment");
  static final GenericContainer<?> DEBEZIUM = Containers.debezium(KAFKA);
  static KafkaProducer<String, Object> producer;
  static EventLog events;
  static boolean connectorRegistered;

  static {
    Startables.deepStart(KAFKA, REGISTRY, POSTGRES, DEBEZIUM).join();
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
    producer = EventLog.avroProducer(KAFKA.getBootstrapServers(), registry);
    events = new EventLog(KAFKA.getBootstrapServers(), registry, "payment.payment");
  }

  @AfterAll
  static void close() {
    producer.close();
    events.close();
  }

  @Autowired TestRestTemplate http;

  @BeforeEach
  void connector() throws Exception {
    if (!connectorRegistered) {
      Containers.registerConnector(DEBEZIUM, "payment-outbox");
      connectorRegistered = true;
    }
  }

  @Test
  void reservedOrderIsChargedOnceEvenIfEventIsRedelivered() {
    UUID order = UUID.randomUUID();
    var reserved = reserved(order, 10_000);
    send(order, reserved);
    send(order, reserved); // reentrega
    send(order, reserved(order, 10_000)); // mesmo pedido, outro eventId

    assertThat(events.awaitTypes(order, 1)).containsExactly("PaymentCompleted");
    await().during(Duration.ofSeconds(2)).until(() -> events.forKey(order).size() == 1);
    assertThat(payment(order))
        .containsEntry("status", "COMPLETED")
        .containsEntry("amountCents", 10_000);
  }

  @Test
  void declinedPaymentPublishesPaymentFailed() {
    UUID order = UUID.randomUUID();
    send(order, reserved(order, 10_013)); // centavos 13: recusa determinística
    assertThat(events.awaitTypes(order, 1)).containsExactly("PaymentFailed");
    assertThat(events.last(order, PaymentFailed.class).getReason()).contains("recusado");
    assertThat(payment(order)).containsEntry("status", "FAILED");
  }

  @Test
  void refundIsAppliedOnce() {
    UUID order = UUID.randomUUID();
    send(order, reserved(order, 5_000));
    events.awaitTypes(order, 1);
    var refund =
        new RefundRequested(UUID.randomUUID().toString(), Instant.now(), order.toString(), 5_000L);
    send(order, refund);
    send(order, refund);
    assertThat(events.awaitTypes(order, 2)).containsExactly("PaymentCompleted", "PaymentRefunded");
    await().during(Duration.ofSeconds(2)).until(() -> events.forKey(order).size() == 2);
    assertThat(payment(order)).containsEntry("status", "REFUNDED");
  }

  @Test
  @SuppressWarnings("unchecked")
  void gatewayOutageGoesToDltWithoutChargingOrPublishing() {
    UUID order = UUID.randomUUID();
    send(order, reserved(order, 10_099)); // centavos 99: erro técnico determinístico
    await()
        .atMost(Duration.ofSeconds(30))
        .until(
            () ->
                ((List<Map<String, Object>>)
                        http.getForObject("/admin/dlt/order.order.DLT", List.class))
                    .stream().anyMatch(l -> order.toString().equals(l.get("key"))));
    assertThat(payment(order)).containsEntry("status", "PENDING");
    assertThat(events.forKey(order)).isEmpty();
    assertThat(
            http.getForEntity("/payments/{id}", String.class, UUID.randomUUID())
                .getStatusCode()
                .value())
        .isEqualTo(404);
  }

  private static OrderReserved reserved(UUID order, long amount) {
    return new OrderReserved(
        UUID.randomUUID().toString(),
        Instant.now(),
        order.toString(),
        UUID.randomUUID().toString(),
        amount,
        "BRL");
  }

  private static void send(UUID order, Object event) {
    EventLog.send(producer, "order.order", order, event);
  }

  @SuppressWarnings("unchecked")
  private Map<String, Object> payment(UUID order) {
    await()
        .atMost(Duration.ofSeconds(30))
        .until(
            () ->
                http.getForEntity("/payments/{id}", Map.class, order)
                    .getStatusCode()
                    .is2xxSuccessful());
    return http.getForObject("/payments/{id}", Map.class, order);
  }
}
