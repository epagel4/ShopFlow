package com.shopflow.gateway;

import io.micrometer.observation.ObservationPredicate;
import java.net.InetSocketAddress;
import java.util.Optional;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.cloud.gateway.filter.ratelimit.RedisRateLimiter;
import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.cloud.gateway.route.builder.GatewayFilterSpec;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpMethod;
import org.springframework.http.server.reactive.observation.ServerRequestObservationContext;
import reactor.core.publisher.Mono;

/**
 * Porta de entrada pública. As rotas são uma lista explícita do que é público: nada de /** por
 * serviço. Ficam de fora o POST /orders (aceita preços do chamador, só o cart pode chamar), os
 * /admin/** (DLT, envio e entrega), o /availability e os /actuator dos serviços.
 *
 * <p>shortcut: sem autenticação (ADR-0001); os headers X-Customer-Id e X-Seller-Id vêm do cliente
 * como estão. Com um IdP, o gateway passaria a derivá-los do token e a descartar os recebidos.
 */
@SpringBootApplication
public class GatewayApplication {

  public static void main(String[] args) {
    SpringApplication.run(GatewayApplication.class, args);
  }

  /** Healthcheck e scrape do Prometheus em /actuator não viram traces (encheriam o Jaeger). */
  @Bean
  ObservationPredicate skipActuatorObservations() {
    return (name, context) ->
        !(context instanceof ServerRequestObservationContext request
            && request.getCarrier().getPath().value().startsWith("/actuator"));
  }

  @Bean
  RedisRateLimiter rateLimiter(
      @Value("${gateway.rate-limit.replenish-per-second}") int replenish,
      @Value("${gateway.rate-limit.burst}") int burst) {
    return new RedisRateLimiter(replenish, burst, 1);
  }

  /** Limite por cliente; sem identificação, por IP. */
  @Bean
  KeyResolver clientKey() {
    return exchange -> {
      var headers = exchange.getRequest().getHeaders();
      return Mono.just(
          Optional.ofNullable(headers.getFirst("X-Customer-Id"))
              .map(id -> "customer:" + id)
              .or(
                  () ->
                      Optional.ofNullable(headers.getFirst("X-Seller-Id"))
                          .map(id -> "seller:" + id))
              .orElseGet(
                  () ->
                      "ip:"
                          + Optional.ofNullable(exchange.getRequest().getRemoteAddress())
                              .map(InetSocketAddress::getHostString)
                              .orElse("unknown")));
    };
  }

  @Bean
  RouteLocator routes(
      RouteLocatorBuilder routes,
      RedisRateLimiter limiter,
      KeyResolver key,
      @Value("${gateway.services.catalog}") String catalog,
      @Value("${gateway.services.inventory}") String inventory,
      @Value("${gateway.services.cart}") String cart,
      @Value("${gateway.services.order}") String order,
      @Value("${gateway.services.search}") String search) {
    java.util.function.Function<GatewayFilterSpec, GatewayFilterSpec> limited =
        f -> f.requestRateLimiter(c -> c.setRateLimiter(limiter).setKeyResolver(key));
    return routes
        .routes()
        .route(
            "catalog",
            r ->
                r.path(
                        "/api/catalog/sellers",
                        "/api/catalog/categories",
                        "/api/catalog/products/**")
                    .filters(f -> limited.apply(f.stripPrefix(2)))
                    .uri(catalog))
        .route(
            "search",
            r -> r.path("/api/search").filters(f -> limited.apply(f.stripPrefix(1))).uri(search))
        .route(
            "stock",
            r ->
                r.path("/api/stock/**")
                    .filters(f -> limited.apply(f.stripPrefix(1)))
                    .uri(inventory))
        .route(
            "cart",
            r ->
                r.path("/api/cart", "/api/cart/**")
                    .filters(f -> limited.apply(f.stripPrefix(1)))
                    .uri(cart))
        // histórico do cliente (read model CQRS); só GET: POST /orders segue interno
        .route(
            "order-history",
            r ->
                r.method(HttpMethod.GET)
                    .and()
                    .path("/api/orders")
                    .filters(f -> limited.apply(f.stripPrefix(1)))
                    .uri(order))
        .route(
            "order-get",
            r ->
                r.method(HttpMethod.GET)
                    .and()
                    .path("/api/orders/{id}")
                    .filters(f -> limited.apply(f.stripPrefix(1)))
                    .uri(order))
        .route(
            "order-cancel",
            r ->
                r.method(HttpMethod.POST)
                    .and()
                    .path("/api/orders/{id}/cancel")
                    .filters(f -> limited.apply(f.stripPrefix(1)))
                    .uri(order))
        // agregação local: passa pelo rate limit e cai no OrderSummaryController
        .route(
            "order-summary",
            r ->
                r.method(HttpMethod.GET)
                    .and()
                    .path("/api/orders/{id}/summary")
                    .filters(f -> limited.apply(f.setPath(OrderSummaryController.PATH)))
                    .uri("forward:/"))
        .build();
  }
}
