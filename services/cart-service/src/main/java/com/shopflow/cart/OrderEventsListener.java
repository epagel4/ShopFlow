package com.shopflow.cart;

import com.shopflow.contracts.order.OrderCreated;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Remover itens é idempotente por natureza: reentrega não tem efeito extra. */
@Component
class OrderEventsListener {

  private final CartService cart;

  OrderEventsListener(CartService cart) {
    this.cart = cart;
  }

  @KafkaListener(topics = "order.order")
  void on(ConsumerRecord<String, Object> record) {
    if (record.value() instanceof OrderCreated e) {
      cart.removeOrdered(
          UUID.fromString(e.getCustomerId()),
          e.getItems().stream().map(i -> UUID.fromString(i.getProductId())).toList());
    }
  }
}
