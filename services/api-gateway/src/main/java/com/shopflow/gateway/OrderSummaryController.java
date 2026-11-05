package com.shopflow.gateway;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/**
 * Agregação: pedido + pagamento numa resposta. O pedido vem primeiro porque o order-service valida
 * o dono (404 para outro cliente); o pagamento só é buscado depois disso, para não vazar dados.
 * Pagamento indisponível degrada para {@code payment: null, paymentUnavailable: true}.
 */
@RestController
class OrderSummaryController {

  static final String PATH = "/_aggregate/orders/{id}/summary";
  private static final ParameterizedTypeReference<Map<String, Object>> JSON =
      new ParameterizedTypeReference<>() {};

  private final WebClient order;
  private final WebClient payment;

  OrderSummaryController(
      WebClient.Builder builder,
      @Value("${gateway.services.order}") String orderUrl,
      @Value("${gateway.services.payment}") String paymentUrl) {
    this.order = builder.clone().baseUrl(orderUrl).build();
    this.payment = builder.clone().baseUrl(paymentUrl).build();
  }

  @GetMapping(PATH)
  Mono<Map<String, Object>> summary(
      @PathVariable UUID id,
      @RequestHeader("X-Customer-Id") UUID customer,
      ServerWebExchange exchange) {
    // só via rota do gateway (com rate limit); acesso direto a /_aggregate não existe
    if (exchange.getAttribute(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR) == null) {
      return Mono.error(new ResponseStatusException(HttpStatus.NOT_FOUND));
    }
    return order
        .get()
        .uri("/orders/{id}", id)
        .header("X-Customer-Id", customer.toString())
        .retrieve()
        .bodyToMono(JSON)
        .timeout(Duration.ofSeconds(2))
        .onErrorMap(
            e -> !(e instanceof WebClientResponseException.NotFound),
            e ->
                new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "pedidos indisponível"))
        .onErrorMap(
            WebClientResponseException.NotFound.class,
            e -> new ResponseStatusException(HttpStatus.NOT_FOUND))
        .flatMap(
            o ->
                payment
                    .get()
                    .uri("/payments/{id}", id)
                    .retrieve()
                    .bodyToMono(JSON)
                    .timeout(Duration.ofSeconds(1))
                    .map(p -> summary(o, p, false))
                    .onErrorResume(
                        WebClientResponseException.NotFound.class,
                        e -> Mono.just(summary(o, null, false)))
                    .onErrorResume(e -> Mono.just(summary(o, null, true))));
  }

  private static Map<String, Object> summary(
      Map<String, Object> order, Map<String, Object> payment, boolean paymentUnavailable) {
    var out = new LinkedHashMap<String, Object>();
    out.put("order", order);
    out.put("payment", payment);
    out.put("paymentUnavailable", paymentUnavailable);
    return out;
  }
}
