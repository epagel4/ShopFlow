package com.shopflow.inventory.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.util.UUID;

/** Estoque de um produto: físico (onHand) e quanto dele está preso em reservas ativas. */
@Entity
@Table(name = "stock_item")
public class StockItem {

  @Id
  @Column(name = "product_id")
  private UUID productId;

  @Column(name = "seller_id")
  private UUID sellerId;

  @Column(name = "on_hand")
  private int onHand;

  private int reserved;

  @Version private Long version;

  protected StockItem() {}

  public static StockItem register(UUID productId, UUID sellerId) {
    var s = new StockItem();
    s.productId = productId;
    s.sellerId = sellerId;
    return s;
  }

  public int available() {
    return onHand - reserved;
  }

  public void replenish(int quantity) {
    if (quantity <= 0) {
      throw new DomainException("quantidade deve ser positiva");
    }
    onHand += quantity;
  }

  void reserve(int quantity) {
    if (quantity > available()) {
      throw new IllegalStateException("reserva maior que o disponível em " + productId);
    }
    reserved += quantity;
  }

  void release(int quantity) {
    reserved -= quantity;
  }

  /** Reserva vira baixa: sai do reservado e do físico. */
  void commit(int quantity) {
    reserved -= quantity;
    onHand -= quantity;
  }

  void giveBack(int quantity) {
    onHand += quantity;
  }

  public void requireOwner(UUID sellerId) {
    if (!this.sellerId.equals(sellerId)) {
      throw new ForbiddenException("produto pertence a outro vendedor");
    }
  }

  public UUID getProductId() {
    return productId;
  }

  public int getOnHand() {
    return onHand;
  }

  public int getReserved() {
    return reserved;
  }
}
