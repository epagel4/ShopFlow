package com.shopflow.payment;

import com.shopflow.contracts.order.OrderReserved;
import com.shopflow.contracts.order.RefundRequested;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Políticas P7 (cobrar ao reservar) e P12 (estornar quando pedido). */
@Component
class OrderEventsListener {

  private final PaymentService payments;

  OrderEventsListener(PaymentService payments) {
    this.payments = payments;
  }

  @KafkaListener(topics = "order.order")
  void on(ConsumerRecord<String, Object> record) {
    switch (record.value()) {
      case OrderReserved e -> payments.charge(UUID.fromString(e.getOrderId()), e.getAmountCents());
      case RefundRequested e -> payments.refund(UUID.fromString(e.getOrderId()));
      case null, default -> {}
    }
  }
}
