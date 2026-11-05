package com.shopflow.order.messaging;

import com.shopflow.contracts.inventory.StockCommitFailed;
import com.shopflow.contracts.inventory.StockReservationExpired;
import com.shopflow.contracts.inventory.StockReservationFailed;
import com.shopflow.contracts.inventory.StockReserved;
import com.shopflow.contracts.payment.PaymentCompleted;
import com.shopflow.contracts.payment.PaymentFailed;
import com.shopflow.contracts.payment.PaymentRefunded;
import com.shopflow.order.application.OrderService;
import com.shopflow.order.domain.Order;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Políticas P6, P8 e P10 do Event Storming: o pedido reage a inventory e payment. */
@Component
class SagaListener {

  private final OrderService orders;

  SagaListener(OrderService orders) {
    this.orders = orders;
  }

  @KafkaListener(topics = {"inventory.stock", "payment.payment"})
  void on(ConsumerRecord<String, Object> record) {
    switch (record.value()) {
      case StockReserved e -> react(e.getOrderId(), e.getEventId(), Order::onStockReserved);
      case StockReservationFailed e ->
          react(e.getOrderId(), e.getEventId(), Order::onStockReservationFailed);
      case StockReservationExpired e ->
          react(e.getOrderId(), e.getEventId(), Order::onReservationExpired);
      case StockCommitFailed e -> react(e.getOrderId(), e.getEventId(), Order::onStockCommitFailed);
      case PaymentCompleted e -> react(e.getOrderId(), e.getEventId(), Order::onPaymentCompleted);
      case PaymentFailed e -> react(e.getOrderId(), e.getEventId(), Order::onPaymentFailed);
      case PaymentRefunded e -> react(e.getOrderId(), e.getEventId(), Order::onPaymentRefunded);
      // StockCommitted, StockReservationReleased, StockReturned: confirmações sem efeito no pedido
      case null, default -> {}
    }
  }

  private void react(
      String orderId, String eventId, java.util.function.BiPredicate<Order, java.time.Instant> r) {
    orders.react(UUID.fromString(orderId), eventId, r);
  }
}
