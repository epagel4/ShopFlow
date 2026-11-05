package com.shopflow.inventory.messaging;

import com.shopflow.contracts.catalog.ProductCreated;
import com.shopflow.inventory.application.InventoryService;
import com.shopflow.kafka.ProcessedMessages;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class CatalogEventsListener {

  private final InventoryService inventory;
  private final ProcessedMessages processed;

  CatalogEventsListener(InventoryService inventory, ProcessedMessages processed) {
    this.inventory = inventory;
    this.processed = processed;
  }

  /** Só interessa ProductCreated; os demais eventos do tópico são ignorados. */
  @KafkaListener(topics = "catalog.product")
  @Transactional
  public void on(ConsumerRecord<String, Object> record) {
    if (record.value() instanceof ProductCreated e && processed.firstTime(e.getEventId())) {
      inventory.registerProduct(
          UUID.fromString(e.getProductId()), UUID.fromString(e.getSellerId()));
    }
  }
}
