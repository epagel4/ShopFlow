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
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.web.client.RestClient;

/**
 * Contrato order-service → inventory-service: o que a pré-checagem de disponibilidade precisa da
 * resposta, e nada além disso (campos extras do provedor não quebram o contrato).
 */
@Tag("contract")
@ExtendWith(PactConsumerTestExt.class)
class InventoryContractTest {

  static final UUID STOCKED = UUID.fromString("0f0f0f0f-0000-4000-8000-000000000001");
  static final UUID UNKNOWN = UUID.fromString("0f0f0f0f-0000-4000-8000-000000000002");

  @Pact(consumer = "order-service", provider = "inventory-service")
  V4Pact availabilityOfStockedProduct(PactDslWithProvider builder) {
    return builder
        .given("produto com estoque", Map.of("productId", STOCKED.toString(), "available", 7))
        .uponReceiving("pré-checagem de produto com estoque")
        .method("GET")
        .path("/availability")
        .query("productIds=" + STOCKED)
        .willRespondWith()
        .status(200)
        .body(
            new PactDslJsonBody()
                .minArrayLike("items", 1)
                .uuid("productId", STOCKED)
                .integerType("available", 7)
                .closeObject()
                .closeArray())
        .toPact(V4Pact.class);
  }

  @Pact(consumer = "order-service", provider = "inventory-service")
  V4Pact availabilityOfUnknownProduct(PactDslWithProvider builder) {
    return builder
        .given("produto inexistente")
        .uponReceiving("pré-checagem de produto desconhecido")
        .method("GET")
        .path("/availability")
        .query("productIds=" + UNKNOWN)
        .willRespondWith()
        .status(200)
        .body(new PactDslJsonBody().array("items").closeArray()) // desconhecido = ausente da lista
        .toPact(V4Pact.class);
  }

  @Test
  @PactTestFor(pactMethod = "availabilityOfStockedProduct", pactVersion = PactSpecVersion.V4)
  void readsAvailableQuantity(MockServer server) {
    var result = client(server).availability(List.of(STOCKED));
    assertThat(result).contains(Map.of(STOCKED, 7));
  }

  @Test
  @PactTestFor(pactMethod = "availabilityOfUnknownProduct", pactVersion = PactSpecVersion.V4)
  void unknownProductIsAbsent(MockServer server) {
    assertThat(client(server).availability(List.of(UNKNOWN))).contains(Map.of());
  }

  private static InventoryClient client(MockServer server) {
    return new InventoryClient(RestClient.builder(), server.getUrl(), Duration.ofSeconds(2));
  }
}
