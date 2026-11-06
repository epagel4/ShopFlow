package com.shopflow.order.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Matriz completa: todo estado × todo gatilho. "-" = no-op (estado e eventos inalterados), ERROR =
 * comando recusado com InvalidTransitionException.
 */
class OrderStateMachineTest {

  static final Instant NOW = Instant.parse("2026-01-01T10:00:00Z");

  @ParameterizedTest(name = "{0} + {1} → {2} {3}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          CREATED   | stockReserved    | RESERVED  | Reserved
          CREATED   | stockFailed      | CANCELLED | Cancelled:OUT_OF_STOCK
          CREATED   | expired          | -         | -
          CREATED   | paymentCompleted | -         | -
          CREATED   | paymentFailed    | -         | -
          CREATED   | commitFailed     | -         | -
          CREATED   | customerCancel   | CANCELLED | Cancelled:CUSTOMER_REQUEST
          CREATED   | ship             | ERROR     | -
          CREATED   | deliver          | ERROR     | -
          RESERVED  | stockReserved    | -         | -
          RESERVED  | stockFailed      | -         | -
          RESERVED  | expired          | CANCELLED | Cancelled:RESERVATION_EXPIRED
          RESERVED  | paymentCompleted | PAID      | Paid
          RESERVED  | paymentFailed    | CANCELLED | Cancelled:PAYMENT_FAILED
          RESERVED  | commitFailed     | -         | -
          RESERVED  | customerCancel   | CANCELLED | Cancelled:CUSTOMER_REQUEST
          RESERVED  | ship             | ERROR     | -
          RESERVED  | deliver          | ERROR     | -
          PAID      | stockReserved    | -         | -
          PAID      | stockFailed      | -         | -
          PAID      | expired          | -         | -
          PAID      | paymentCompleted | -         | -
          PAID      | paymentFailed    | -         | -
          PAID      | commitFailed     | CANCELLED | Cancelled:STOCK_UNAVAILABLE+RefundRequested
          PAID      | customerCancel   | CANCELLED | Cancelled:CUSTOMER_REQUEST+RefundRequested
          PAID      | ship             | SHIPPED   | Shipped
          PAID      | deliver          | ERROR     | -
          SHIPPED   | stockReserved    | -         | -
          SHIPPED   | expired          | -         | -
          SHIPPED   | paymentCompleted | -         | -
          SHIPPED   | commitFailed     | -         | -
          SHIPPED   | customerCancel   | ERROR     | -
          SHIPPED   | ship             | ERROR     | -
          SHIPPED   | deliver          | DELIVERED | Delivered
          DELIVERED | paymentCompleted | -         | -
          DELIVERED | commitFailed     | -         | -
          DELIVERED | customerCancel   | ERROR     | -
          DELIVERED | ship             | ERROR     | -
          DELIVERED | deliver          | ERROR     | -
          CANCELLED | stockReserved    | -         | -
          CANCELLED | stockFailed      | -         | -
          CANCELLED | expired          | -         | -
          CANCELLED | paymentCompleted | CANCELLED | RefundRequested
          CANCELLED | paymentFailed    | -         | -
          CANCELLED | commitFailed     | -         | -
          CANCELLED | customerCancel   | ERROR     | -
          CANCELLED | ship             | ERROR     | -
          CANCELLED | deliver          | ERROR     | -
          """)
  void transitions(OrderStatus from, String trigger, String expectedStatus, String expectedEvents) {
    Order order = orderIn(from);
    Consumer<Order> action = trigger(trigger);

    if ("ERROR".equals(expectedStatus)) {
      assertThatThrownBy(() -> action.accept(order)).isInstanceOf(InvalidTransitionException.class);
      assertThat(order.getStatus()).isEqualTo(from);
      assertThat(order.pullEvents()).isEmpty();
      return;
    }
    action.accept(order);
    assertThat(order.getStatus())
        .isEqualTo("-".equals(expectedStatus) ? from : OrderStatus.valueOf(expectedStatus));
    assertThat(order.pullEvents().stream().map(OrderStateMachineTest::describe).toList())
        .isEqualTo("-".equals(expectedEvents) ? List.of() : List.of(expectedEvents.split("\\+")));
  }

  @Test
  void refundLifecycle() {
    var order = orderIn(OrderStatus.PAID);
    order.cancelByCustomer(NOW);
    assertThat(order.getPaymentStatus()).isEqualTo(Order.PaymentStatus.REFUND_REQUESTED);
    order.pullEvents();
    // PaymentCompleted repetido não pede um segundo estorno
    assertThat(order.onPaymentCompleted(NOW)).isFalse();
    assertThat(order.onPaymentRefunded(NOW)).isTrue();
    assertThat(order.getPaymentStatus()).isEqualTo(Order.PaymentStatus.REFUNDED);
    assertThat(order.onPaymentRefunded(NOW)).isFalse();
    assertThat(order.pullEvents()).isEmpty();
  }

  @Test
  void lateRefundRequestHappensOnlyOnce() {
    var order = orderIn(OrderStatus.CANCELLED);
    assertThat(order.onPaymentCompleted(NOW)).isTrue();
    assertThat(order.onPaymentCompleted(NOW)).isFalse();
    assertThat(order.pullEvents()).hasSize(1);
  }

  @Test
  void placeValidatesItemsAndComputesTotal() {
    UUID p = UUID.randomUUID();
    var order =
        Order.place(
            UUID.randomUUID(),
            null,
            List.of(new Order.Item(p, "A", 2, 1500), new Order.Item(UUID.randomUUID(), "B", 1, 99)),
            NOW);
    assertThat(order.getTotalCents()).isEqualTo(3099);
    assertThat(order.pullEvents()).containsExactly(new OrderEvent.Created());
    assertThatThrownBy(() -> Order.place(UUID.randomUUID(), null, List.of(), NOW))
        .isInstanceOf(DomainException.class);
    assertThatThrownBy(
            () ->
                Order.place(
                    UUID.randomUUID(),
                    null,
                    List.of(new Order.Item(p, "A", 1, 10), new Order.Item(p, "A", 1, 10)),
                    NOW))
        .isInstanceOf(DomainException.class);
  }

  // ---------- helpers ----------

  static Order orderIn(OrderStatus status) {
    var o =
        Order.place(
            UUID.randomUUID(), null, List.of(new Order.Item(UUID.randomUUID(), "X", 1, 1000)), NOW);
    switch (status) {
      case CREATED -> {}
      case RESERVED -> o.onStockReserved(NOW);
      case PAID -> {
        o.onStockReserved(NOW);
        o.onPaymentCompleted(NOW);
      }
      case SHIPPED -> {
        o.onStockReserved(NOW);
        o.onPaymentCompleted(NOW);
        o.ship(NOW);
      }
      case DELIVERED -> {
        o.onStockReserved(NOW);
        o.onPaymentCompleted(NOW);
        o.ship(NOW);
        o.deliver(NOW);
      }
      case CANCELLED -> o.onStockReservationFailed(NOW);
    }
    assertThat(o.getStatus()).isEqualTo(status);
    o.pullEvents();
    return o;
  }

  static Consumer<Order> trigger(String name) {
    return switch (name) {
      case "stockReserved" -> o -> o.onStockReserved(NOW);
      case "stockFailed" -> o -> o.onStockReservationFailed(NOW);
      case "expired" -> o -> o.onReservationExpired(NOW);
      case "paymentCompleted" -> o -> o.onPaymentCompleted(NOW);
      case "paymentFailed" -> o -> o.onPaymentFailed(NOW);
      case "commitFailed" -> o -> o.onStockCommitFailed(NOW);
      case "customerCancel" -> o -> o.cancelByCustomer(NOW);
      case "ship" -> o -> o.ship(NOW);
      case "deliver" -> o -> o.deliver(NOW);
      default -> throw new IllegalArgumentException(name);
    };
  }

  static String describe(OrderEvent e) {
    return switch (e) {
      case OrderEvent.Cancelled c -> "Cancelled:" + c.reason();
      default -> e.getClass().getSimpleName();
    };
  }

  /** A projeção do histórico (OrderHistoryProjection) usa a ordem do enum como "só avança". */
  @Test
  void everyTransitionMovesForwardInEnumOrder() {
    for (OrderStatus from : OrderStatus.values()) {
      for (OrderStatus to : OrderStatus.values()) {
        if (from.canMoveTo(to)) {
          assertThat(to.ordinal()).as(from + " → " + to).isGreaterThan(from.ordinal());
        }
      }
    }
  }
}
