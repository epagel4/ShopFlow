package com.shopflow.order.domain;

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
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;

/**
 * Agregado do pedido e dono do estado da saga coreografada.
 *
 * <p>Reações a eventos ({@code on*}) devolvem false quando o evento não se aplica ao estado atual
 * (chegou tarde, fora de ordem ou repetido). Isso é um no-op, não um erro: a saga converge pelas
 * compensações já disparadas. Comandos de usuário ({@link #cancelByCustomer}, {@link #ship}, {@link
 * #deliver}) lançam {@link InvalidTransitionException} quando a transição não é permitida.
 */
@Entity
@Table(name = "orders")
public class Order {

  public enum PaymentStatus {
    NONE,
    CAPTURED,
    REFUND_REQUESTED,
    REFUNDED
  }

  public enum CancelReason {
    OUT_OF_STOCK,
    PAYMENT_FAILED,
    RESERVATION_EXPIRED,
    STOCK_UNAVAILABLE,
    CUSTOMER_REQUEST
  }

  @Embeddable
  public record Item(
      @Column(name = "product_id") UUID productId,
      String name,
      int quantity,
      @Column(name = "unit_price_cents") long unitPriceCents) {}

  @Id private UUID id;

  @Column(name = "customer_id")
  private UUID customerId;

  @Column(name = "idempotency_key")
  private String idempotencyKey;

  // EAGER: os itens sempre são lidos junto (views e eventos), inclusive fora da transação
  @ElementCollection(fetch = FetchType.EAGER)
  @CollectionTable(name = "order_item", joinColumns = @JoinColumn(name = "order_id"))
  private List<Item> items = new ArrayList<>();

  @Column(name = "total_cents")
  private long totalCents;

  @Enumerated(EnumType.STRING)
  private OrderStatus status;

  @Enumerated(EnumType.STRING)
  @Column(name = "payment_status")
  private PaymentStatus paymentStatus;

  @Enumerated(EnumType.STRING)
  @Column(name = "cancel_reason")
  private CancelReason cancelReason;

  @Column(name = "created_at")
  private Instant createdAt;

  @Column(name = "updated_at")
  private Instant updatedAt;

  @Version private Long version;

  @Transient private final List<OrderEvent> pending = new ArrayList<>();

  protected Order() {}

  public static Order place(UUID customerId, String idempotencyKey, List<Item> items, Instant now) {
    if (items == null || items.isEmpty()) {
      throw new DomainException("pedido sem itens");
    }
    var seen = new HashSet<UUID>();
    for (var item : items) {
      if (item.quantity() <= 0 || item.unitPriceCents() <= 0) {
        throw new DomainException("quantidade e preço devem ser positivos");
      }
      if (!seen.add(item.productId())) {
        throw new DomainException("produto repetido no pedido: " + item.productId());
      }
    }
    var o = new Order();
    o.id = UUID.randomUUID();
    o.customerId = customerId;
    o.idempotencyKey = idempotencyKey;
    o.items.addAll(items);
    o.totalCents = items.stream().mapToLong(i -> i.unitPriceCents() * i.quantity()).sum();
    o.status = OrderStatus.CREATED;
    o.paymentStatus = PaymentStatus.NONE;
    o.createdAt = now;
    o.updatedAt = now;
    o.pending.add(new OrderEvent.Created());
    return o;
  }

  // ---------- reações da saga ----------

  public boolean onStockReserved(Instant now) {
    if (!move(OrderStatus.CREATED, OrderStatus.RESERVED, now)) {
      return false;
    }
    pending.add(new OrderEvent.Reserved());
    return true;
  }

  public boolean onStockReservationFailed(Instant now) {
    return status == OrderStatus.CREATED && cancel(CancelReason.OUT_OF_STOCK, now);
  }

  /** Se já está PAID, ignora: o OrderPaid em trânsito faz o inventory tentar rebaixar. */
  public boolean onReservationExpired(Instant now) {
    return status == OrderStatus.RESERVED && cancel(CancelReason.RESERVATION_EXPIRED, now);
  }

  public boolean onPaymentCompleted(Instant now) {
    if (move(OrderStatus.RESERVED, OrderStatus.PAID, now)) {
      paymentStatus = PaymentStatus.CAPTURED;
      pending.add(new OrderEvent.Paid());
      return true;
    }
    // pagamento capturado depois do cancelamento (hot spot #3): estorna
    if (status == OrderStatus.CANCELLED && paymentStatus == PaymentStatus.NONE) {
      requestRefund(now);
      return true;
    }
    return false;
  }

  public boolean onPaymentFailed(Instant now) {
    return status == OrderStatus.RESERVED && cancel(CancelReason.PAYMENT_FAILED, now);
  }

  /** Pago, mas a reserva expirou e o estoque acabou: cancela e estorna. */
  public boolean onStockCommitFailed(Instant now) {
    return status == OrderStatus.PAID && cancel(CancelReason.STOCK_UNAVAILABLE, now);
  }

  public boolean onPaymentRefunded(Instant now) {
    if (paymentStatus != PaymentStatus.REFUND_REQUESTED) {
      return false;
    }
    paymentStatus = PaymentStatus.REFUNDED;
    updatedAt = now;
    return true;
  }

  // ---------- comandos ----------

  public void cancelByCustomer(Instant now) {
    if (!cancel(CancelReason.CUSTOMER_REQUEST, now)) {
      throw new InvalidTransitionException(status, OrderStatus.CANCELLED);
    }
  }

  public void ship(Instant now) {
    if (!move(OrderStatus.PAID, OrderStatus.SHIPPED, now)) {
      throw new InvalidTransitionException(status, OrderStatus.SHIPPED);
    }
    pending.add(new OrderEvent.Shipped());
  }

  public void deliver(Instant now) {
    if (!move(OrderStatus.SHIPPED, OrderStatus.DELIVERED, now)) {
      throw new InvalidTransitionException(status, OrderStatus.DELIVERED);
    }
    pending.add(new OrderEvent.Delivered());
  }

  /** Eventos gerados desde a última chamada; o chamador os publica na mesma transação. */
  public List<OrderEvent> pullEvents() {
    var out = List.copyOf(pending);
    pending.clear();
    return out;
  }

  private boolean move(OrderStatus from, OrderStatus to, Instant now) {
    if (status != from || !status.canMoveTo(to)) {
      return false;
    }
    status = to;
    updatedAt = now;
    return true;
  }

  private boolean cancel(CancelReason reason, Instant now) {
    if (!status.canMoveTo(OrderStatus.CANCELLED)) {
      return false;
    }
    boolean captured = paymentStatus == PaymentStatus.CAPTURED;
    status = OrderStatus.CANCELLED;
    cancelReason = reason;
    updatedAt = now;
    pending.add(new OrderEvent.Cancelled(reason));
    if (captured) {
      requestRefund(now);
    }
    return true;
  }

  private void requestRefund(Instant now) {
    paymentStatus = PaymentStatus.REFUND_REQUESTED;
    updatedAt = now;
    pending.add(new OrderEvent.RefundRequested(totalCents));
  }

  public UUID getId() {
    return id;
  }

  public UUID getCustomerId() {
    return customerId;
  }

  public List<Item> getItems() {
    return List.copyOf(items);
  }

  public long getTotalCents() {
    return totalCents;
  }

  public OrderStatus getStatus() {
    return status;
  }

  public PaymentStatus getPaymentStatus() {
    return paymentStatus;
  }

  public CancelReason getCancelReason() {
    return cancelReason;
  }

  public Instant getCreatedAt() {
    return createdAt;
  }

  public Instant getUpdatedAt() {
    return updatedAt;
  }
}
