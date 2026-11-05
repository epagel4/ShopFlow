package com.shopflow.cart;

import io.github.resilience4j.bulkhead.annotation.Bulkhead;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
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
 * <p>Retry (backoff exponencial + jitter) → CircuitBreaker → Bulkhead → timeout HTTP. Sem fallback:
 * sem o preço atual não há como adicionar o item, então o carrinho responde 503 rápido (circuito
 * aberto) em vez de pendurar a requisição.
 */
@Component
public class CatalogClient {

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

  @Retry(name = "catalog")
  @CircuitBreaker(name = "catalog")
  @Bulkhead(name = "catalog")
  public Optional<ProductInfo> find(UUID productId) {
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
