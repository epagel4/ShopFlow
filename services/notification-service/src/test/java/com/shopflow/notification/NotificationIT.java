package com.shopflow.notification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.shopflow.contracts.order.CancellationReason;
import com.shopflow.contracts.order.OrderCancelled;
import com.shopflow.contracts.order.OrderCreated;
import com.shopflow.contracts.order.OrderItem;
import com.shopflow.contracts.order.OrderPaid;
import com.shopflow.contracts.order.OrderShipped;
import com.shopflow.contracts.payment.PaymentRefunded;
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
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "shopflow.kafka.retry.attempts=1",
      "shopflow.kafka.retry.initial-interval-ms=100"
    })
class NotificationIT {

  static final KafkaContainer KAFKA = Containers.kafka();
  static final GenericContainer<?> REGISTRY = Containers.schemaRegistry(KAFKA);
  static final PostgreSQLContainer<?> POSTGRES =
      Containers.postgres("postgres-notification", "notification");
  static final GenericContainer<?> MAILHOG = Containers.mailhog();
  static KafkaProducer<String, Object> producer;

  static {
    Startables.deepStart(KAFKA, REGISTRY, POSTGRES, MAILHOG).join();
  }

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) {
    r.add("DB_URL", POSTGRES::getJdbcUrl);
    r.add("KAFKA_BOOTSTRAP", KAFKA::getBootstrapServers);
    r.add("SCHEMA_REGISTRY_URL", () -> Containers.httpUrl(REGISTRY, 8081));
    r.add("MAIL_HOST", MAILHOG::getHost);
    r.add("MAIL_PORT", () -> MAILHOG.getMappedPort(1025));
  }

  @BeforeAll
  static void producer() {
    producer =
        EventLog.avroProducer(KAFKA.getBootstrapServers(), Containers.httpUrl(REGISTRY, 8081));
  }

  @AfterAll
  static void close() {
    producer.close();
  }

  @Autowired TestRestTemplate http;

  @Test
  void orderMilestonesSendOneEmailEachEvenWithDuplicates() {
    UUID customer = UUID.randomUUID();
    UUID order = UUID.randomUUID();
    send(order, created(order, customer, 12_990));
    var paid = new OrderPaid(id(), Instant.now(), order.toString());
    send(order, paid);
    send(order, paid); // reentrega
    send(order, new OrderShipped(id(), Instant.now(), order.toString()));

    await().atMost(Duration.ofSeconds(30)).until(() -> subjects(customer).size() >= 3);
    await().during(Duration.ofSeconds(2)).until(() -> subjects(customer).size() == 3);
    assertThat(subjects(customer))
        .anyMatch(s -> s.contains("Recebemos seu pedido"))
        .anyMatch(s -> s.contains("Pagamento confirmado"))
        .anyMatch(s -> s.contains("Pedido enviado"));
  }

  @Test
  void cancellationAndRefundAreExplained() {
    UUID customer = UUID.randomUUID();
    UUID order = UUID.randomUUID();
    send(order, created(order, customer, 5_013));
    send(
        order,
        new OrderCancelled(
            id(), Instant.now(), order.toString(), CancellationReason.PAYMENT_FAILED, null));
    send(order, new PaymentRefunded(id(), Instant.now(), order.toString(), id(), 5_013L));

    await().atMost(Duration.ofSeconds(30)).until(() -> bodies(customer).size() == 3);
    assertThat(String.join("\n", bodies(customer)))
        .contains("pagamento recusado")
        .contains("R$ 50,13");
  }

  @Test
  void cancellationV2CarriesTheCustomerWithoutLookup() {
    UUID customer = UUID.randomUUID();
    UUID order = UUID.randomUUID(); // sem OrderCreated: o e-mail depende só do campo novo
    send(
        order,
        new OrderCancelled(
            id(),
            Instant.now(),
            order.toString(),
            CancellationReason.OUT_OF_STOCK,
            customer.toString()));
    await().atMost(Duration.ofSeconds(30)).until(() -> bodies(customer).size() == 1);
    assertThat(bodies(customer).get(0)).contains("produto sem estoque");
  }

  @Test
  @SuppressWarnings("unchecked")
  void eventForUnknownOrderGoesToDlt() {
    UUID order = UUID.randomUUID();
    send(order, new OrderPaid(id(), Instant.now(), order.toString()));
    await()
        .atMost(Duration.ofSeconds(30))
        .until(
            () ->
                ((List<Map<String, Object>>)
                        http.getForObject("/admin/dlt/order.order.DLT", List.class))
                    .stream().anyMatch(l -> order.toString().equals(l.get("key"))));
  }

  // ---------- helpers ----------

  private static String id() {
    return UUID.randomUUID().toString();
  }

  private static OrderCreated created(UUID order, UUID customer, long total) {
    return OrderCreated.newBuilder()
        .setEventId(id())
        .setOccurredAt(Instant.now())
        .setOrderId(order.toString())
        .setCustomerId(customer.toString())
        .setItems(List.of(new OrderItem(UUID.randomUUID().toString(), 1, total)))
        .setTotalCents(total)
        .setCurrency("BRL")
        .build();
  }

  private static void send(UUID order, Object event) {
    String topic = event instanceof PaymentRefunded ? "payment.payment" : "order.order";
    EventLog.send(producer, topic, order, event);
  }

  @SuppressWarnings("unchecked")
  private static List<Map<String, Object>> messages(UUID customer) {
    String url =
        Containers.httpUrl(MAILHOG, 8025)
            + "/api/v2/search?kind=to&query="
            + customer
            + "@clientes.shopflow.dev";
    Map<String, Object> result = new RestTemplate().getForObject(url, Map.class);
    return (List<Map<String, Object>>) result.get("items");
  }

  @SuppressWarnings("unchecked")
  private static List<String> subjects(UUID customer) {
    return messages(customer).stream()
        .map(
            m ->
                ((Map<String, List<String>>)
                        ((Map<String, Object>) m.get("Content")).get("Headers"))
                    .get("Subject")
                    .get(0))
        .map(NotificationIT::decode)
        .toList();
  }

  /** Assuntos com caracteres não-ASCII chegam em MIME encoded-word. */
  private static String decode(String mimeHeader) {
    try {
      return jakarta.mail.internet.MimeUtility.decodeText(mimeHeader);
    } catch (java.io.UnsupportedEncodingException e) {
      throw new IllegalStateException(e);
    }
  }

  @SuppressWarnings("unchecked")
  private static List<String> bodies(UUID customer) {
    return messages(customer).stream()
        .map(m -> (String) ((Map<String, Object>) m.get("Content")).get("Body"))
        .toList();
  }
}
