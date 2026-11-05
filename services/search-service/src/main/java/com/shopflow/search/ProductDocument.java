package com.shopflow.search;

import com.shopflow.contracts.catalog.ProductCreated;

public record ProductDocument(
    String id,
    String sku,
    String name,
    String description,
    String sellerId,
    String categoryId,
    String categoryName,
    long priceCents,
    String status) {

  static ProductDocument from(ProductCreated e) {
    return new ProductDocument(
        e.getProductId(),
        e.getSku(),
        e.getName(),
        e.getDescription(),
        e.getSellerId(),
        e.getCategoryId(),
        e.getCategoryName(),
        e.getPriceCents(),
        "ACTIVE");
  }

  ProductDocument withPriceCents(long newPrice) {
    return new ProductDocument(
        id, sku, name, description, sellerId, categoryId, categoryName, newPrice, status);
  }

  ProductDocument discontinued() {
    return new ProductDocument(
        id, sku, name, description, sellerId, categoryId, categoryName, priceCents, "DISCONTINUED");
  }
}
