package com.shopflow.order.application;

import io.github.resilience4j.bulkhead.annotation.Bulkhead;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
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

/**
 * Pré-checagem de disponibilidade (decisão #6). É uma otimização, não uma garantia: quem decide é a
 * reserva na saga. Por isso, qualquer falha degrada para "aceitar o pedido".
 *
 * <p>Ordem dos aspectos (de fora para dentro): Retry → CircuitBreaker → Bulkhead → chamada com
 * timeout. O fallback fica no Retry, que é o mais externo: assim ele só age depois das
 * retentativas, e responde na hora quando o circuito está aberto ou o bulkhead está cheio (exceções
 * não retentáveis).
 */
@Component
public class InventoryClient {

  private static final Logger log = LoggerFactory.getLogger(InventoryClient.class);

  record Availability(UUID productId, int available) {}

  record AvailabilityResponse(List<Availability> items) {}

  private final RestClient http;

  InventoryClient(
      RestClient.Builder builder,
      @Value("${order.inventory-url}") String url,
      @Value("${order.inventory-timeout:PT1S}") Duration timeout) {
    var client = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(500)).build();
    var factory = new JdkClientHttpRequestFactory(client);
    factory.setReadTimeout(timeout);
    this.http = builder.baseUrl(url).requestFactory(factory).build();
  }

  /** Vazio se o inventory não respondeu (degradação). Produto ausente do mapa = indisponível. */
  @Retry(name = "inventory", fallbackMethod = "unknownAvailability")
  @CircuitBreaker(name = "inventory")
  @Bulkhead(name = "inventory")
  public Optional<Map<UUID, Integer>> availability(Collection<UUID> productIds) {
    var response =
        http.get()
            .uri(
                b -> b.path("/availability").queryParam("productIds", productIds.toArray()).build())
            .retrieve()
            .body(AvailabilityResponse.class);
    return Optional.of(
        response.items().stream()
            .collect(Collectors.toMap(Availability::productId, Availability::available)));
  }

  Optional<Map<UUID, Integer>> unknownAvailability(Collection<UUID> productIds, Throwable cause) {
    log.warn(
        "pré-checagem indisponível ({}); pedido segue e a saga decide",
        cause.getClass().getSimpleName());
    return Optional.empty();
  }
}
