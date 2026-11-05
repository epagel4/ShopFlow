package com.shopflow.order.application;

import static org.assertj.core.api.Assertions.assertThat;

import au.com.dius.pact.consumer.MockServer;
import au.com.dius.pact.consumer.dsl.PactDslJsonBody;
import au.com.dius.pact.consumer.dsl.PactDslWithProvider;
import au.com.dius.pact.consumer.junit5.PactConsumerTestExt;
import au.com.dius.pact.consumer.junit5.PactTestFor;
import au.com.dius.pact.core.model.PactSpecVersion;
import au.com.dius.pact.core.model.V4Pact;
import au.com.dius.pact.core.model.annotations.Pact;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.web.client.RestClient;

/** Contrato order-service → payment-service usado pela reconciliação. */
@Tag("contract")
@ExtendWith(PactConsumerTestExt.class)
class PaymentContractTest {

  static final UUID PAID_ORDER = UUID.fromString("0f0f0f0f-0000-4000-8000-0000000000a1");
  static final UUID ORDER_WITHOUT_PAYMENT = UUID.fromString("0f0f0f0f-0000-4000-8000-0000000000a2");

  @Pact(consumer = "order-service", provider = "payment-service")
  V4Pact completedPayment(PactDslWithProvider builder) {
    return builder
        .given("pagamento concluído", Map.of("orderId", PAID_ORDER.toString()))
        .uponReceiving("status do pagamento de um pedido cobrado")
        .method("GET")
        .path("/payments/" + PAID_ORDER)
        .willRespondWith()
        .status(200)
        .body(
            new PactDslJsonBody()
                .uuid("orderId", PAID_ORDER)
                .stringMatcher("status", "PENDING|COMPLETED|FAILED|REFUNDED", "COMPLETED"))
        .toPact(V4Pact.class);
  }

  @Pact(consumer = "order-service", provider = "payment-service")
  V4Pact noPayment(PactDslWithProvider builder) {
    return builder
        .given("pedido sem pagamento", Map.of("orderId", ORDER_WITHOUT_PAYMENT.toString()))
        .uponReceiving("status de pedido ainda não cobrado")
        .method("GET")
        .path("/payments/" + ORDER_WITHOUT_PAYMENT)
        .willRespondWith()
        .status(404)
        .toPact(V4Pact.class);
  }

  @Test
  @PactTestFor(pactMethod = "completedPayment", pactVersion = PactSpecVersion.V4)
  void readsPaymentStatus(MockServer server) {
    assertThat(client(server).status(PAID_ORDER)).contains("COMPLETED");
  }

  @Test
  @PactTestFor(pactMethod = "noPayment", pactVersion = PactSpecVersion.V4)
  void missingPaymentIsEmpty(MockServer server) {
    assertThat(client(server).status(ORDER_WITHOUT_PAYMENT)).isEmpty();
  }

  private static PaymentClient client(MockServer server) {
    return new PaymentClient(RestClient.builder(), server.getUrl());
  }
}
