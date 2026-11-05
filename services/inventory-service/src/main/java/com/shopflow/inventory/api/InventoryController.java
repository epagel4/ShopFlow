package com.shopflow.inventory.api;

import com.shopflow.inventory.application.InventoryService;
import com.shopflow.inventory.domain.Reservation;
import com.shopflow.inventory.domain.StockItem;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
class InventoryController {

  private final InventoryService inventory;

  InventoryController(InventoryService inventory) {
    this.inventory = inventory;
  }

  record Replenish(@Positive int quantity) {}

  record StockView(UUID productId, int onHand, int reserved, int available) {
    static StockView of(StockItem s) {
      return new StockView(s.getProductId(), s.getOnHand(), s.getReserved(), s.available());
    }
  }

  record Availability(UUID productId, int available) {}

  record AvailabilityResponse(List<Availability> items) {}

  record ReservationView(
      UUID orderId,
      String status,
      String failureReason,
      Instant expiresAt,
      List<Reservation.Line> lines) {}

  @GetMapping("/stock/{productId}")
  StockView get(@PathVariable UUID productId) {
    return StockView.of(inventory.get(productId));
  }

  @PostMapping("/stock/{productId}/replenish")
  StockView replenish(
      @RequestHeader("X-Seller-Id") UUID sellerId,
      @PathVariable UUID productId,
      @Valid @RequestBody Replenish body) {
    return StockView.of(inventory.replenish(sellerId, productId, body.quantity()));
  }

  /**
   * Pré-checagem síncrona do order-service (não reserva nada). Produto desconhecido não aparece na
   * resposta; o cliente deve tratá-lo como indisponível.
   */
  @GetMapping("/availability")
  AvailabilityResponse availability(@RequestParam @Size(min = 1, max = 100) List<UUID> productIds) {
    var available = inventory.availability(productIds);
    return new AvailabilityResponse(
        available.entrySet().stream()
            .map(e -> new Availability(e.getKey(), e.getValue()))
            .sorted(java.util.Comparator.comparing(Availability::productId))
            .toList());
  }

  @GetMapping("/reservations/{orderId}")
  ReservationView reservation(@PathVariable UUID orderId) {
    var r = inventory.reservation(orderId);
    return new ReservationView(
        r.getOrderId(),
        r.getStatus().name(),
        r.getFailureReason() == null ? null : r.getFailureReason().name(),
        r.getExpiresAt(),
        r.getLines());
  }
}
