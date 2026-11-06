package com.shopflow.gateway;

import static org.assertj.core.api.Assertions.assertThat;

import com.shopflow.testsupport.Containers;
import com.shopflow.testsupport.HttpStub;
import com.shopflow.testsupport.HttpStub.Response;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;

/**
 * Um único stub HTTP faz papel de todos os serviços; os caminhos recebidos mostram o roteamento.
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {"gateway.rate-limit.replenish-per-second=5", "gateway.rate-limit.burst=5"})
class GatewayIT {

  static final HttpStub STUB = HttpStub.start();
  static final GenericContainer<?> REDIS = Containers.redis();
  static final UUID OWNER = UUID.randomUUID();
  static final UUID ORDER = UUID.randomUUID();
  static final UUID ORDER_WITHOUT_PAYMENT_SERVICE = UUID.randomUUID();

  static {
    REDIS.start();
    STUB.on("GET", "/", req -> Response.json(200, "{\"path\":\"" + req.path() + "\"}"));
    STUB.on("PUT", "/", req -> Response.json(200, "{}"));
    STUB.on("POST", "/", req -> Response.json(200, "{}"));
    STUB.on(
        "GET",
        "/orders/",
        req ->
            OWNER.toString().equals(req.header("X-Customer-Id"))
                ? Response.json(
                    200, "{\"id\":\"" + req.path().substring(8) + "\",\"status\":\"PAID\"}")
                : Response.json(404, "{}")); // order-service esconde pedidos de outros clientes
    STUB.on(
        "GET",
        "/payments/",
        req ->
            req.path().endsWith(ORDER_WITHOUT_PAYMENT_SERVICE.toString())
                ? new Response(200, "{}", 3_000) // lento demais: estoura o timeout de 1 s
                : Response.json(200, "{\"status\":\"COMPLETED\",\"amountCents\":1000}"));
  }

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) {
    r.add("REDIS_HOST", REDIS::getHost);
    r.add("REDIS_PORT", () -> REDIS.getMappedPort(6379));
    for (var svc : List.of("CATALOG", "INVENTORY", "CART", "ORDER", "PAYMENT", "SEARCH")) {
      r.add(svc + "_URL", STUB::url);
    }
  }

  @AfterAll
  static void stop() {
    STUB.close();
  }

  @Autowired TestRestTemplate http;

  @Test
  void publicRoutesStripPrefixAndKeepHeaders() {
    UUID customer = UUID.randomUUID();
    assertThat(call(HttpMethod.GET, "/api/catalog/products/p1", customer).getStatusCode())
        .isEqualTo(HttpStatus.OK);
    call(HttpMethod.GET, "/api/search?q=caneca", customer);
    call(HttpMethod.PUT, "/api/cart/items/p1", customer);
    call(HttpMethod.POST, "/api/cart/checkout", customer);
    call(HttpMethod.GET, "/api/stock/p1", customer);
    call(HttpMethod.POST, "/api/orders/" + ORDER + "/cancel", customer);
    call(HttpMethod.GET, "/api/orders", customer);

    var seen =
        STUB.requests.stream()
            .filter(r -> customer.toString().equals(r.header("X-Customer-Id")))
            .toList();
    assertThat(seen)
        .extracting(r -> r.method() + " " + r.path() + (r.query() == null ? "" : "?" + r.query()))
        .containsExactly(
            "GET /products/p1",
            "GET /search?q=caneca",
            "PUT /cart/items/p1",
            "POST /cart/checkout",
            "GET /stock/p1",
            "POST /orders/" + ORDER + "/cancel",
            "GET /orders");
  }

  @Test
  void internalEndpointsAreNotExposed() {
    UUID customer = UUID.randomUUID();
    int before = STUB.requests.size();
    for (var probe :
        List.of(
            "POST /api/orders",
            "GET /api/admin/orders/x",
            "POST /api/orders/" + ORDER + "/ship",
            "GET /api/catalog/actuator/health",
            "GET /api/stock/../availability?productIds=x",
            "GET /api/stock/%2e%2e/availability?productIds=x",
            "GET /api/stock/..%2Favailability?productIds=x",
            "GET /api/availability?productIds=x",
            "GET /_aggregate/orders/" + ORDER + "/summary")) {
      var parts = probe.split(" ", 2);
      assertThat(call(HttpMethod.valueOf(parts[0]), parts[1], customer).getStatusCode().value())
          .as(probe)
          .isIn(400, 404, 405);
    }
    assertThat(STUB.requests.subList(before, STUB.requests.size()))
        .noneMatch(
            r ->
                r.path().startsWith("/admin")
                    || r.path().equals("/availability")
                    || r.path().equals("/orders"));
  }

  @Test
  void rateLimitIsPerCustomer() {
    UUID noisy = UUID.randomUUID();
    var statuses = new ArrayList<Integer>();
    for (int i = 0; i < 15; i++) {
      statuses.add(call(HttpMethod.GET, "/api/stock/p1", noisy).getStatusCode().value());
    }
    assertThat(statuses).contains(429).contains(200);
    assertThat(call(HttpMethod.GET, "/api/stock/p1", UUID.randomUUID()).getStatusCode())
        .isEqualTo(HttpStatus.OK);
  }

  @Test
  @SuppressWarnings("unchecked")
  void summaryAggregatesOrderAndPayment() {
    var body = call(HttpMethod.GET, "/api/orders/" + ORDER + "/summary", OWNER).getBody();
    assertThat((Map<String, Object>) body.get("order")).containsEntry("status", "PAID");
    assertThat((Map<String, Object>) body.get("payment")).containsEntry("status", "COMPLETED");
    assertThat(body).containsEntry("paymentUnavailable", false);
  }

  @Test
  void summaryDegradesWhenPaymentIsSlow() {
    long start = System.nanoTime();
    var resp =
        call(HttpMethod.GET, "/api/orders/" + ORDER_WITHOUT_PAYMENT_SERVICE + "/summary", OWNER);
    assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(resp.getBody())
        .containsEntry("paymentUnavailable", true)
        .containsEntry("payment", null);
    assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofMillis(2_500));
  }

  @Test
  void summaryOfSomeoneElsesOrderIsNotFound() {
    int before = STUB.requests.size();
    assertThat(
            call(HttpMethod.GET, "/api/orders/" + ORDER + "/summary", UUID.randomUUID())
                .getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
    // não consulta o pagamento de um pedido que não é do cliente
    assertThat(STUB.requests.subList(before, STUB.requests.size()))
        .noneMatch(r -> r.path().startsWith("/payments"));
  }

  @SuppressWarnings("rawtypes")
  private ResponseEntity<Map> call(HttpMethod method, String path, UUID customer) {
    var headers = new HttpHeaders();
    headers.set("X-Customer-Id", customer.toString());
    // URI crua: sem reescapar "%", para os testes de travessia enviarem exatamente o caminho
    return http.exchange(
        java.net.URI.create(http.getRootUri() + path),
        method,
        new HttpEntity<>(null, headers),
        Map.class);
  }
}
