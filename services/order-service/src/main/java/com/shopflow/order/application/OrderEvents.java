package com.shopflow.order.application;

import com.shopflow.contracts.order.CancellationReason;
import com.shopflow.contracts.order.OrderCancelled;
import com.shopflow.contracts.order.OrderCreated;
import com.shopflow.contracts.order.OrderDelivered;
import com.shopflow.contracts.order.OrderItem;
import com.shopflow.contracts.order.OrderPaid;
import com.shopflow.contracts.order.OrderReserved;
import com.shopflow.contracts.order.OrderShipped;
import com.shopflow.contracts.order.RefundRequested;
import com.shopflow.order.domain.Order;
import com.shopflow.order.domain.OrderEvent;
import java.time.Instant;
import java.util.UUID;
import org.apache.avro.specific.SpecificRecordBase;

/** Tradução dos eventos de domínio para a Published Language (Avro). */
final class OrderEvents {

  static final String CURRENCY = "BRL";

  private OrderEvents() {}

  static SpecificRecordBase toAvro(Order o, OrderEvent event) {
    String eventId = UUID.randomUUID().toString();
    Instant now = Instant.now();
    String orderId = o.getId().toString();
    return switch (event) {
      case OrderEvent.Created c ->
          OrderCreated.newBuilder()
              .setEventId(eventId)
              .setOccurredAt(now)
              .setOrderId(orderId)
              .setCustomerId(o.getCustomerId().toString())
              .setItems(
                  o.getItems().stream()
                      .map(
                          i ->
                              new OrderItem(
                                  i.productId().toString(), i.quantity(), i.unitPriceCents()))
                      .toList())
              .setTotalCents(o.getTotalCents())
              .setCurrency(CURRENCY)
              .build();
      case OrderEvent.Reserved r ->
          new OrderReserved(
              eventId, now, orderId, o.getCustomerId().toString(), o.getTotalCents(), CURRENCY);
      case OrderEvent.Paid p -> new OrderPaid(eventId, now, orderId);
      case OrderEvent.Cancelled c ->
          OrderCancelled.newBuilder()
              .setEventId(eventId)
              .setOccurredAt(now)
              .setOrderId(orderId)
              .setReason(CancellationReason.valueOf(c.reason().name()))
              .setCustomerId(o.getCustomerId().toString())
              .build();
      case OrderEvent.RefundRequested r ->
          new RefundRequested(eventId, now, orderId, r.amountCents());
      case OrderEvent.Shipped s -> new OrderShipped(eventId, now, orderId);
      case OrderEvent.Delivered d -> new OrderDelivered(eventId, now, orderId);
    };
  }
}
