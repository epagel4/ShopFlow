package com.shopflow.inventory.domain;

import jakarta.persistence.CollectionTable;
import jakarta.persistence.Column;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Embeddable;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.Version;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Reserva de estoque de um pedido (tudo-ou-nada). Uma por pedido: o orderId é a chave e garante
 * idempotência do comando de reserva.
 *
 * <pre>
 * ACTIVE ──release──▶ RELEASED      REJECTED (terminal)
 *   │ ├───expire───▶ EXPIRED
 *   │ └───commit───▶ COMMITTED ──release──▶ RETURNED
 * </pre>
 */
@Entity
public class Reservation {

  public enum Status {
    ACTIVE,
    REJECTED,
    RELEASED,
    EXPIRED,
    COMMITTED,
    RETURNED
  }

  public enum FailureReason {
    OUT_OF_STOCK,
    UNKNOWN_PRODUCT
  }

  /** O que o release fez com o estoque. */
  public enum ReleaseOutcome {
    RELEASED,
    RETURNED,
    NOTHING
  }

  @Embeddable
  public record Line(@Column(name = "product_id") UUID productId, int quantity) {}

  @Id
  @Column(name = "order_id")
  private UUID orderId;

  @Enumerated(EnumType.STRING)
  private Status status;

  @Column(name = "created_at")
  private Instant createdAt;

  @Column(name = "expires_at")
  private Instant expiresAt;

  @Enumerated(EnumType.STRING)
  @Column(name = "failure_reason")
  private FailureReason failureReason;

  // EAGER: os itens sempre são lidos junto (views e eventos), inclusive fora da transação
  @ElementCollection(fetch = FetchType.EAGER)
  @CollectionTable(name = "reservation_line", joinColumns = @JoinColumn(name = "order_id"))
  private List<Line> lines = new ArrayList<>();

  @Version private Long version;

  protected Reservation() {}

  /** Reserva todos os itens ou nenhum. Os StockItems já devem estar travados pelo chamador. */
  public static Reservation reserve(
      UUID orderId,
      Map<UUID, Integer> items,
      Map<UUID, StockItem> stock,
      Instant now,
      Duration ttl) {
    var r = new Reservation();
    r.orderId = orderId;
    r.createdAt = now;
    r.expiresAt = now.plus(ttl);
    items.forEach((productId, qty) -> r.lines.add(new Line(productId, qty)));

    var unknown = items.keySet().stream().filter(id -> !stock.containsKey(id)).sorted().toList();
    var insufficient =
        items.entrySet().stream()
            .filter(e -> stock.containsKey(e.getKey()))
            .filter(e -> stock.get(e.getKey()).available() < e.getValue())
            .map(Map.Entry::getKey)
            .sorted()
            .toList();
    if (!unknown.isEmpty() || !insufficient.isEmpty()) {
      r.status = Status.REJECTED;
      r.failureReason =
          unknown.isEmpty() ? FailureReason.OUT_OF_STOCK : FailureReason.UNKNOWN_PRODUCT;
      return r;
    }
    items.forEach((productId, qty) -> stock.get(productId).reserve(qty));
    r.status = Status.ACTIVE;
    return r;
  }

  /** Produtos que impediram a reserva (desconhecidos ou sem saldo). */
  public List<UUID> blockingProducts(Map<UUID, StockItem> stock) {
    return lines.stream()
        .filter(
            l ->
                !stock.containsKey(l.productId())
                    || stock.get(l.productId()).available() < l.quantity())
        .map(Line::productId)
        .sorted()
        .toList();
  }

  public ReleaseOutcome release(Map<UUID, StockItem> stock) {
    switch (status) {
      case ACTIVE -> {
        lines.forEach(l -> stock.get(l.productId()).release(l.quantity()));
        status = Status.RELEASED;
        return ReleaseOutcome.RELEASED;
      }
      case COMMITTED -> {
        lines.forEach(l -> stock.get(l.productId()).giveBack(l.quantity()));
        status = Status.RETURNED;
        return ReleaseOutcome.RETURNED;
      }
      default -> {
        return ReleaseOutcome.NOTHING;
      }
    }
  }

  /**
   * @return false se não está ativa (já expirada, liberada, etc.).
   */
  public boolean commit(Map<UUID, StockItem> stock) {
    if (status != Status.ACTIVE) {
      return false;
    }
    lines.forEach(l -> stock.get(l.productId()).commit(l.quantity()));
    status = Status.COMMITTED;
    return true;
  }

  /**
   * Pedido pago depois que a reserva expirou: reserva e baixa de novo, de uma vez, se ainda houver
   * saldo para todos os itens. @return false se não está expirada ou falta saldo.
   */
  public boolean recommitAfterExpiry(Map<UUID, StockItem> stock) {
    if (status != Status.EXPIRED || !blockingProducts(stock).isEmpty()) {
      return false;
    }
    lines.forEach(
        l -> {
          stock.get(l.productId()).reserve(l.quantity());
          stock.get(l.productId()).commit(l.quantity());
        });
    status = Status.COMMITTED;
    return true;
  }

  /**
   * @return false se ainda não venceu ou não está ativa.
   */
  public boolean expire(Map<UUID, StockItem> stock, Instant now) {
    if (status != Status.ACTIVE || now.isBefore(expiresAt)) {
      return false;
    }
    lines.forEach(l -> stock.get(l.productId()).release(l.quantity()));
    status = Status.EXPIRED;
    return true;
  }

  public List<UUID> productIds() {
    return lines.stream().map(Line::productId).sorted().toList();
  }

  public UUID getOrderId() {
    return orderId;
  }

  public Status getStatus() {
    return status;
  }

  public Instant getExpiresAt() {
    return expiresAt;
  }

  public FailureReason getFailureReason() {
    return failureReason;
  }

  public List<Line> getLines() {
    return List.copyOf(lines);
  }
}
