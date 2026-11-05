package com.shopflow.payment;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

/** PENDING → COMPLETED → REFUNDED, ou PENDING → FAILED. Transições repetidas são no-op. */
@Entity
public class Payment {

  public enum Status {
    PENDING,
    COMPLETED,
    FAILED,
    REFUNDED
  }

  @Id private UUID id;

  @Column(name = "order_id")
  private UUID orderId;

  @Column(name = "amount_cents")
  private long amountCents;

  @Enumerated(EnumType.STRING)
  private Status status;

  @Column(name = "failure_reason")
  private String failureReason;

  @Column(name = "created_at")
  private Instant createdAt;

  @Column(name = "updated_at")
  private Instant updatedAt;

  @Version private Long version;

  protected Payment() {}

  static Payment pending(UUID orderId, long amountCents, Instant now) {
    var p = new Payment();
    p.id = UUID.randomUUID();
    p.orderId = orderId;
    p.amountCents = amountCents;
    p.status = Status.PENDING;
    p.createdAt = now;
    p.updatedAt = now;
    return p;
  }

  boolean complete(Instant now) {
    return move(Status.PENDING, Status.COMPLETED, now);
  }

  boolean fail(String reason, Instant now) {
    boolean moved = move(Status.PENDING, Status.FAILED, now);
    if (moved) {
      failureReason = reason;
    }
    return moved;
  }

  boolean refund(Instant now) {
    return move(Status.COMPLETED, Status.REFUNDED, now);
  }

  private boolean move(Status from, Status to, Instant now) {
    if (status != from) {
      return false;
    }
    status = to;
    updatedAt = now;
    return true;
  }

  public UUID getId() {
    return id;
  }

  public UUID getOrderId() {
    return orderId;
  }

  public long getAmountCents() {
    return amountCents;
  }

  public Status getStatus() {
    return status;
  }

  public String getFailureReason() {
    return failureReason;
  }
}
