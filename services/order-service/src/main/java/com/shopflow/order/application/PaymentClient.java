package com.shopflow.order.application;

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

/** Consulta de status usada pela reconciliação (política P16). Falhas sobem para o job. */
@Component
public class PaymentClient {

  record PaymentView(UUID orderId, String status) {}

  private final RestClient http;

  PaymentClient(RestClient.Builder builder, @Value("${order.payment-url}") String url) {
    var client = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(500)).build();
    var factory = new JdkClientHttpRequestFactory(client);
    factory.setReadTimeout(Duration.ofSeconds(2));
    this.http = builder.baseUrl(url).requestFactory(factory).build();
  }

  /** Status do pagamento (PENDING, COMPLETED, FAILED, REFUNDED) ou vazio se não existe. */
  @Retry(name = "payment")
  @CircuitBreaker(name = "payment")
  @Bulkhead(name = "payment")
  public Optional<String> status(UUID orderId) {
    try {
      var view = http.get().uri("/payments/{id}", orderId).retrieve().body(PaymentView.class);
      return Optional.ofNullable(view).map(PaymentView::status);
    } catch (HttpClientErrorException.NotFound e) {
      return Optional.empty();
    }
  }
}
