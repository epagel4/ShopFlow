package com.shopflow.catalog.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Version;
import java.util.UUID;

@Entity
public class Product {

  public enum Status {
    ACTIVE,
    DISCONTINUED
  }

  @Id private UUID id;

  @Column(name = "seller_id")
  private UUID sellerId;

  private String sku;
  private String name;
  private String description;

  @Column(name = "category_id")
  private UUID categoryId;

  @Column(name = "price_cents")
  private long priceCents;

  @Enumerated(EnumType.STRING)
  private Status status;

  /** Trava otimista e versão publicada nos eventos (consumidores descartam versões antigas). */
  @Version private Long version;

  protected Product() {}

  public static Product create(
      UUID sellerId,
      String sku,
      String name,
      String description,
      UUID categoryId,
      long priceCents) {
    requirePositive(priceCents);
    var p = new Product();
    p.id = UUID.randomUUID();
    p.sellerId = sellerId;
    p.sku = sku;
    p.name = name;
    p.description = description;
    p.categoryId = categoryId;
    p.priceCents = priceCents;
    p.status = Status.ACTIVE;
    return p;
  }

  /**
   * @return false se o preço já era esse (nada muda, nenhum evento).
   */
  public boolean changePrice(long newPriceCents) {
    if (status != Status.ACTIVE) {
      throw new DomainException("produto descontinuado não muda de preço");
    }
    requirePositive(newPriceCents);
    if (newPriceCents == priceCents) {
      return false;
    }
    priceCents = newPriceCents;
    return true;
  }

  /**
   * @return false se já estava descontinuado.
   */
  public boolean discontinue() {
    if (status == Status.DISCONTINUED) {
      return false;
    }
    status = Status.DISCONTINUED;
    return true;
  }

  public void requireOwner(UUID sellerId) {
    if (!this.sellerId.equals(sellerId)) {
      throw new ForbiddenException("produto pertence a outro vendedor");
    }
  }

  private static void requirePositive(long priceCents) {
    if (priceCents <= 0) {
      throw new DomainException("preço deve ser positivo");
    }
  }

  public UUID getId() {
    return id;
  }

  public UUID getSellerId() {
    return sellerId;
  }

  public String getSku() {
    return sku;
  }

  public String getName() {
    return name;
  }

  public String getDescription() {
    return description;
  }

  public UUID getCategoryId() {
    return categoryId;
  }

  public long getPriceCents() {
    return priceCents;
  }

  public Status getStatus() {
    return status;
  }

  /** null antes do primeiro flush; o Spring Data usa isso para decidir persist vs merge. */
  public Long getVersion() {
    return version;
  }
}
