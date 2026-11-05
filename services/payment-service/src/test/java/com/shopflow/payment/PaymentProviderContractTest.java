package com.shopflow.payment;

import au.com.dius.pact.provider.junit5.HttpTestTarget;
import au.com.dius.pact.provider.junit5.PactVerificationContext;
import au.com.dius.pact.provider.junitsupport.Provider;
import au.com.dius.pact.provider.junitsupport.State;
import au.com.dius.pact.provider.junitsupport.loader.PactFolder;
import au.com.dius.pact.provider.spring.junit5.PactVerificationSpringProvider;
import com.shopflow.testsupport.Containers;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;

/** Verifica, contra a aplicação real, os pacts gerados pelo order-service (consumidor). */
@Tag("contract")
@Provider("payment-service")
@PactFolder("../../build/pacts")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class PaymentProviderContractTest {

  static final KafkaContainer KAFKA = Containers.kafka();
  static final GenericContainer<?> REGISTRY = Containers.schemaRegistry(KAFKA);
  static final PostgreSQLContainer<?> POSTGRES = Containers.postgres("postgres-payment", "payment");

  static {
    Startables.deepStart(KAFKA, REGISTRY, POSTGRES).join();
  }

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) {
    r.add("DB_URL", POSTGRES::getJdbcUrl);
    r.add("KAFKA_BOOTSTRAP", KAFKA::getBootstrapServers);
    r.add("SCHEMA_REGISTRY_URL", () -> Containers.httpUrl(REGISTRY, 8081));
  }

  @LocalServerPort int port;
  @Autowired PaymentRepository payments;

  @BeforeEach
  void target(PactVerificationContext context) {
    context.setTarget(new HttpTestTarget("localhost", port));
  }

  @TestTemplate
  @ExtendWith(PactVerificationSpringProvider.class)
  void verify(PactVerificationContext context) {
    context.verifyInteraction();
  }

  @State("pagamento concluído")
  void completedPayment(Map<String, Object> params) {
    UUID order = UUID.fromString((String) params.get("orderId"));
    if (payments.findByOrderId(order).isEmpty()) {
      var payment = Payment.pending(order, 10_000, Instant.now());
      payment.complete(Instant.now());
      payments.save(payment);
    }
  }

  @State("pedido sem pagamento")
  void noPayment(Map<String, Object> params) {
    payments
        .findByOrderId(UUID.fromString((String) params.get("orderId")))
        .ifPresent(payments::delete);
  }
}
