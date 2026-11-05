package com.shopflow.order.api;

import com.shopflow.order.application.OrderService;
import com.shopflow.order.domain.Order;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

/**
 * POST /orders é interno: os preços vêm do cart-service, que os obtém do catálogo. O gateway não
 * expõe essa rota; o checkout público é POST /cart/checkout. /admin/** também não é exposto.
 */
@RestController
class OrderController {

  static final String CUSTOMER = "X-Customer-Id";

  private final OrderService orders;

  OrderController(OrderService orders) {
    this.orders = orders;
  }

  record ItemRequest(
      @NotNull UUID productId,
      @NotBlank @Size(max = 200) String name,
      @Positive @Max(99) int quantity,
      @Positive long unitPriceCents) {}

  record PlaceOrder(@NotEmpty @Size(max = 50) List<@Valid ItemRequest> items) {}

  record OrderView(
      UUID id,
      UUID customerId,
      String status,
      String paymentStatus,
      String cancelReason,
      long totalCents,
      List<Order.Item> items,
      Instant createdAt,
      Instant updatedAt) {

    static OrderView of(Order o) {
      return new OrderView(
          o.getId(),
          o.getCustomerId(),
          o.getStatus().name(),
          o.getPaymentStatus().name(),
          o.getCancelReason() == null ? null : o.getCancelReason().name(),
          o.getTotalCents(),
          o.getItems(),
          o.getCreatedAt(),
          o.getUpdatedAt());
    }
  }

  @PostMapping("/orders")
  ResponseEntity<OrderView> place(
      @RequestHeader(CUSTOMER) UUID customerId,
      @RequestHeader(value = "Idempotency-Key", required = false) @Size(max = 100) String key,
      @Valid @RequestBody PlaceOrder body) {
    var items =
        body.items().stream()
            .map(i -> new Order.Item(i.productId(), i.name(), i.quantity(), i.unitPriceCents()))
            .toList();
    var order = orders.place(customerId, key, items);
    return ResponseEntity.created(URI.create("/orders/" + order.getId())).body(OrderView.of(order));
  }

  @GetMapping("/orders/{id}")
  OrderView get(@RequestHeader(CUSTOMER) UUID customerId, @PathVariable UUID id) {
    return OrderView.of(orders.get(customerId, id));
  }

  @PostMapping("/orders/{id}/cancel")
  OrderView cancel(@RequestHeader(CUSTOMER) UUID customerId, @PathVariable UUID id) {
    return OrderView.of(orders.cancel(customerId, id));
  }

  @GetMapping("/admin/orders/{id}")
  OrderView adminGet(@PathVariable UUID id) {
    return OrderView.of(orders.getAny(id));
  }

  @PostMapping("/admin/orders/{id}/ship")
  OrderView ship(@PathVariable UUID id) {
    return OrderView.of(orders.ship(id));
  }

  @PostMapping("/admin/orders/{id}/deliver")
  OrderView deliver(@PathVariable UUID id) {
    return OrderView.of(orders.deliver(id));
  }
}
