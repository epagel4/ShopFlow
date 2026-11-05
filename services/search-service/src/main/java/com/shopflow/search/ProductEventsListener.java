package com.shopflow.search;

import com.shopflow.contracts.catalog.PriceChanged;
import com.shopflow.contracts.catalog.ProductCreated;
import com.shopflow.contracts.catalog.ProductDiscontinued;
import java.io.IOException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
class ProductEventsListener {

  private static final Logger log = LoggerFactory.getLogger(ProductEventsListener.class);

  private final ProductIndex index;

  ProductEventsListener(ProductIndex index) {
    this.index = index;
  }

  @KafkaListener(topics = "catalog.product")
  void on(ConsumerRecord<String, Object> record) throws IOException {
    switch (record.value()) {
      case ProductCreated e -> index.put(ProductDocument.from(e), e.getVersion());
      case PriceChanged e ->
          index.apply(
              e.getProductId(), d -> d.withPriceCents(e.getNewPriceCents()), e.getVersion());
      case ProductDiscontinued e ->
          index.apply(e.getProductId(), ProductDocument::discontinued, e.getVersion());
      case null -> log.debug("tombstone ignorado: {}", record.key());
      // compatibilidade para frente: evento novo no tópico não derruba o consumidor
      default -> log.warn("evento desconhecido ignorado: {}", record.value().getClass().getName());
    }
  }
}
