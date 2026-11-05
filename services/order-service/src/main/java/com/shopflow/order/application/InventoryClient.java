package com.shopflow.order.application;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

/**
 * Pré-checagem de disponibilidade (decisão #6). É uma otimização, não uma garantia: quem decide é a
 * reserva na saga. Por isso, falha aqui degrada para "aceitar o pedido".
 *
 * <p>shortcut: só timeouts; circuit breaker, retry com jitter, bulkhead e testes com Toxiproxy
 * entram na Fase 6.
 */
@Component
class InventoryClient {

  private static final Logger log = LoggerFactory.getLogger(InventoryClient.class);

  record Availability(UUID productId, int available) {}

  record AvailabilityResponse(List<Availability> items) {}

  private final RestClient http;

  InventoryClient(RestClient.Builder builder, @Value("${order.inventory-url}") String url) {
    var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build();
    var factory = new JdkClientHttpRequestFactory(client);
    factory.setReadTimeout(Duration.ofSeconds(2));
    this.http = builder.baseUrl(url).requestFactory(factory).build();
  }

  /** Vazio se o inventory não respondeu. Produto ausente do mapa = indisponível. */
  Optional<Map<UUID, Integer>> availability(Collection<UUID> productIds) {
    try {
      var response =
          http.get()
              .uri(
                  b ->
                      b.path("/availability")
                          .queryParam("productIds", productIds.toArray())
                          .build())
              .retrieve()
              .body(AvailabilityResponse.class);
      return Optional.of(
          response.items().stream()
              .collect(Collectors.toMap(Availability::productId, Availability::available)));
    } catch (RestClientException e) {
      log.warn(
          "inventory indisponível na pré-checagem; pedido segue e a saga decide: {}",
          e.getMessage());
      return Optional.empty();
    }
  }
}
