package com.shopflow.order.domain;

/** Comando incompatível com o estado atual do pedido (HTTP 409). */
public class InvalidTransitionException extends RuntimeException {
  public InvalidTransitionException(OrderStatus from, OrderStatus to) {
    super("pedido em " + from + " não pode ir para " + to);
  }
}
