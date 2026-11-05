package com.shopflow.order.domain;

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

/**
 * Máquina de estados do pedido como tabela explícita de transições (ver docs/event-storming.md).
 *
 * <pre>
 * CREATED ──▶ RESERVED ──▶ PAID ──▶ SHIPPED ──▶ DELIVERED
 *    └──────────┴───────────┴──▶ CANCELLED
 * </pre>
 */
public enum OrderStatus {
  CREATED,
  RESERVED,
  PAID,
  SHIPPED,
  DELIVERED,
  CANCELLED;

  private static final Map<OrderStatus, Set<OrderStatus>> NEXT = new EnumMap<>(OrderStatus.class);

  static {
    NEXT.put(CREATED, EnumSet.of(RESERVED, CANCELLED));
    NEXT.put(RESERVED, EnumSet.of(PAID, CANCELLED));
    NEXT.put(PAID, EnumSet.of(SHIPPED, CANCELLED));
    NEXT.put(SHIPPED, EnumSet.of(DELIVERED));
    NEXT.put(DELIVERED, EnumSet.noneOf(OrderStatus.class));
    NEXT.put(CANCELLED, EnumSet.noneOf(OrderStatus.class));
  }

  public boolean canMoveTo(OrderStatus next) {
    return NEXT.get(this).contains(next);
  }

  public boolean isTerminal() {
    return NEXT.get(this).isEmpty();
  }
}
