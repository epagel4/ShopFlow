package com.shopflow.inventory.messaging;

import com.shopflow.contracts.order.OrderCancelled;
import com.shopflow.contracts.order.OrderCreated;
import com.shopflow.contracts.order.OrderPaid;
import com.shopflow.inventory.application.InventoryService;
import com.shopflow.kafka.ProcessedMessages;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/** Políticas P5 (reservar), P9 (baixar) e P11 (liberar ou devolver) do Event Storming. */
@Component
public class OrderEventsListener {

  private final InventoryService inventory;
  private final ProcessedMessages processed;

  OrderEventsListener(InventoryService inventory, ProcessedMessages processed) {
    this.inventory = inventory;
    this.processed = processed;
  }

  @KafkaListener(topics = "order.order")
  @Transactional
  public void on(ConsumerRecord<String, Object> record) {
    switch (record.value()) {
      case OrderCreated e ->
          once(
              e.getEventId(),
              () ->
                  inventory.reserve(
                      UUID.fromString(e.getOrderId()),
                      e.getItems().stream()
                          .collect(
                              Collectors.toMap(
                                  i -> UUID.fromString(i.getProductId()),
                                  i -> i.getQuantity(),
                                  Integer::sum))));
      case OrderPaid e ->
          once(e.getEventId(), () -> inventory.commit(UUID.fromString(e.getOrderId())));
      case OrderCancelled e ->
          once(e.getEventId(), () -> inventory.release(UUID.fromString(e.getOrderId())));
      case null, default -> {} // eventos que não mexem em estoque
    }
  }

  /** Aplica o efeito só na primeira entrega do evento (mesma transação do efeito). */
  private void once(String eventId, Runnable effect) {
    if (processed.firstTime(eventId)) {
      effect.run();
    }
  }
}
