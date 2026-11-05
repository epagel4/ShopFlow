package com.shopflow.cart;

import io.github.resilience4j.bulkhead.annotation.Bulkhead;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

/**
 * Checkout síncrono cart → order (decisão #5). O POST /orders é interno; os preços enviados vêm do
 * carrinho, que os obteve do catálogo.
 */
@Component
public class OrderClient {

  record PlaceItem(UUID productId, String name, int quantity, long unitPriceCents) {}

  record Placed(UUID id, String status, long totalCents) {}

  static class OrderRejectedException extends RuntimeException {
    OrderRejectedException(String detail) {
      super(detail);
    }
  }

  static class OrderUnavailableException extends RuntimeException {
    OrderUnavailableException(Throwable cause) {
      super("serviço de pedidos indisponível", cause);
    }
  }

  private final RestClient http;

  OrderClient(RestClient.Builder builder, @Value("${cart.order-url}") String orderUrl) {
    var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build();
    var factory = new JdkClientHttpRequestFactory(client);
    factory.setReadTimeout(Duration.ofSeconds(5)); // order faz pré-checagem no inventory
    this.http = builder.baseUrl(orderUrl).requestFactory(factory).build();
  }

  /** Retry é seguro: a Idempotency-Key faz o order devolver o mesmo pedido. */
  @Retry(name = "order")
  @CircuitBreaker(name = "order")
  @Bulkhead(name = "order")
  public Placed place(UUID customer, String idempotencyKey, List<PlaceItem> items) {
    try {
      return http.post()
          .uri("/orders")
          .header("X-Customer-Id", customer.toString())
          .header("Idempotency-Key", idempotencyKey)
          .body(Map.of("items", items))
          .retrieve()
          .body(Placed.class);
    } catch (HttpClientErrorException.Conflict e) { // sem estoque na pré-checagem
      throw new OrderRejectedException(e.getResponseBodyAsString());
    } catch (RestClientException e) {
      throw new OrderUnavailableException(e);
    }
  }
}
