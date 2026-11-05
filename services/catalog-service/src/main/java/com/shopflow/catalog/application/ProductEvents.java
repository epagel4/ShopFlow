package com.shopflow.catalog.application;

import com.shopflow.catalog.domain.Category;
import com.shopflow.catalog.domain.Product;
import com.shopflow.contracts.catalog.PriceChanged;
import com.shopflow.contracts.catalog.ProductCreated;
import com.shopflow.contracts.catalog.ProductDiscontinued;
import java.time.Instant;
import java.util.UUID;

/** Tradução do agregado para a Published Language (Avro). */
final class ProductEvents {

  static final String CURRENCY = "BRL";

  private ProductEvents() {}

  static ProductCreated created(Product p, Category category) {
    return ProductCreated.newBuilder()
        .setEventId(UUID.randomUUID().toString())
        .setOccurredAt(Instant.now())
        .setProductId(p.getId().toString())
        .setVersion(p.getVersion())
        .setSellerId(p.getSellerId().toString())
        .setSku(p.getSku())
        .setName(p.getName())
        .setDescription(p.getDescription())
        .setCategoryId(category.getId().toString())
        .setCategoryName(category.getName())
        .setPriceCents(p.getPriceCents())
        .setCurrency(CURRENCY)
        .build();
  }

  static PriceChanged priceChanged(Product p, long oldPriceCents) {
    return PriceChanged.newBuilder()
        .setEventId(UUID.randomUUID().toString())
        .setOccurredAt(Instant.now())
        .setProductId(p.getId().toString())
        .setVersion(p.getVersion())
        .setOldPriceCents(oldPriceCents)
        .setNewPriceCents(p.getPriceCents())
        .setCurrency(CURRENCY)
        .build();
  }

  static ProductDiscontinued discontinued(Product p) {
    return ProductDiscontinued.newBuilder()
        .setEventId(UUID.randomUUID().toString())
        .setOccurredAt(Instant.now())
        .setProductId(p.getId().toString())
        .setVersion(p.getVersion())
        .build();
  }
}
