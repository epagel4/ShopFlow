package com.shopflow.cart;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

/**
 * Consulta síncrona do preço atual ao adicionar item (decisão #6 do Event Storming).
 *
 * <p>shortcut: só timeouts por enquanto; circuit breaker, retry com jitter e bulkhead entram na
 * Fase 6 (Resilience4j), junto com os testes de falha.
 */
@Component
class CatalogClient {

  record ProductInfo(UUID id, String name, long priceCents, String status, long version) {
    boolean active() {
      return "ACTIVE".equals(status);
    }
  }

  static class CatalogUnavailableException extends RuntimeException {
    CatalogUnavailableException(Throwable cause) {
      super("catálogo indisponível", cause);
    }
  }

  private final RestClient http;

  CatalogClient(RestClient.Builder builder, @Value("${cart.catalog-url}") String catalogUrl) {
    var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build();
    var factory = new JdkClientHttpRequestFactory(client);
    factory.setReadTimeout(Duration.ofSeconds(2));
    this.http = builder.baseUrl(catalogUrl).requestFactory(factory).build();
  }

  Optional<ProductInfo> find(UUID productId) {
    try {
      return Optional.ofNullable(
          http.get().uri("/products/{id}", productId).retrieve().body(ProductInfo.class));
    } catch (HttpClientErrorException.NotFound e) {
      return Optional.empty();
    } catch (RestClientException e) { // timeout, conexão recusada, 5xx
      throw new CatalogUnavailableException(e);
    }
  }
}
