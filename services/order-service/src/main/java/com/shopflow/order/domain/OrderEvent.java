package com.shopflow.order.domain;

/** Eventos de domínio gerados pelo agregado; a camada de aplicação os traduz para Avro. */
public sealed interface OrderEvent {

  record Created() implements OrderEvent {}

  record Reserved() implements OrderEvent {}

  record Paid() implements OrderEvent {}

  record Cancelled(Order.CancelReason reason) implements OrderEvent {}

  record RefundRequested(long amountCents) implements OrderEvent {}

  record Shipped() implements OrderEvent {}

  record Delivered() implements OrderEvent {}
}
