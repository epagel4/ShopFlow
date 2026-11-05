package com.shopflow.cart;

import com.shopflow.contracts.catalog.PriceChanged;
import com.shopflow.contracts.catalog.ProductDiscontinued;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Política P2: recalcula carrinhos quando o preço muda ou o produto sai de venda. Idempotente pela
 * versão do produto (script Lua), sem tabela de mensagens processadas.
 */
@Component
class CatalogEventsListener {

  private static final Logger log = LoggerFactory.getLogger(CatalogEventsListener.class);

  private final CartStore store;

  CatalogEventsListener(CartStore store) {
    this.store = store;
  }

  @KafkaListener(topics = "catalog.product")
  void on(ConsumerRecord<String, Object> record) {
    switch (record.value()) {
      case PriceChanged e -> {
        int carts =
            store.applyToAll(
                UUID.fromString(e.getProductId()),
                e.getVersion(),
                "price",
                String.valueOf(e.getNewPriceCents()));
        log.info(
            "PriceChanged {} v{} aplicado em {} carrinhos",
            e.getProductId(),
            e.getVersion(),
            carts);
      }
      case ProductDiscontinued e ->
          store.applyToAll(UUID.fromString(e.getProductId()), e.getVersion(), "off", "1");
      case null, default -> {} // ProductCreated e eventos futuros não afetam carrinhos
    }
  }
}
