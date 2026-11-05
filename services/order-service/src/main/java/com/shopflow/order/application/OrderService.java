package com.shopflow.order.application;

import com.shopflow.kafka.OutboxWriter;
import com.shopflow.kafka.ProcessedMessages;
import com.shopflow.order.domain.NotFoundException;
import com.shopflow.order.domain.Order;
import com.shopflow.order.domain.OrderRepository;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.function.BiPredicate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@Transactional
public class OrderService {

  static final String TOPIC = "order.order";
  private static final Logger log = LoggerFactory.getLogger(OrderService.class);

  public static class OutOfStockException extends RuntimeException {
    public OutOfStockException(List<UUID> productIds) {
      super("sem estoque para " + productIds);
    }
  }

  private final OrderRepository orders;
  private final InventoryClient inventory;
  private final OutboxWriter outbox;
  private final ProcessedMessages processed;
  private final Clock clock;

  OrderService(
      OrderRepository orders,
      InventoryClient inventory,
      OutboxWriter outbox,
      ProcessedMessages processed,
      Clock clock) {
    this.orders = orders;
    this.inventory = inventory;
    this.outbox = outbox;
    this.processed = processed;
    this.clock = clock;
  }

  /**
   * Início da saga. Mesma Idempotency-Key devolve o pedido já criado. A pré-checagem só recusa
   * quando o inventory responde que falta estoque; se ele não responder, o pedido segue.
   */
  public Order place(UUID customerId, String idempotencyKey, List<Order.Item> items) {
    if (idempotencyKey != null) {
      var existing = orders.findByIdempotencyKey(idempotencyKey);
      if (existing.isPresent() && existing.get().getCustomerId().equals(customerId)) {
        return existing.get();
      }
    }
    inventory
        .availability(items.stream().map(Order.Item::productId).toList())
        .ifPresent(
            available -> {
              var missing =
                  items.stream()
                      .filter(i -> available.getOrDefault(i.productId(), 0) < i.quantity())
                      .map(Order.Item::productId)
                      .toList();
              if (!missing.isEmpty()) {
                throw new OutOfStockException(missing);
              }
            });
    var order =
        orders.saveAndFlush(Order.place(customerId, idempotencyKey, items, clock.instant()));
    publish(order);
    return order;
  }

  /**
   * Aplica um evento da saga uma única vez (processed_message na mesma transação). Pedido
   * desconhecido é anomalia: a exceção leva a retry e DLT.
   */
  public boolean react(UUID orderId, String eventId, BiPredicate<Order, Instant> reaction) {
    if (!processed.firstTime(eventId)) {
      return false;
    }
    var order =
        orders
            .lock(orderId)
            .orElseThrow(
                () -> new IllegalStateException("evento para pedido desconhecido " + orderId));
    boolean applied = reaction.test(order, clock.instant());
    if (!applied) {
      log.info(
          "evento {} não se aplica ao pedido {} em {}; ignorado",
          eventId,
          orderId,
          order.getStatus());
    }
    publish(order);
    return applied;
  }

  /**
   * Aplica o status consultado no payment como se fosse o evento. O eventId é determinístico por
   * (pedido, status): reconciliar duas vezes é no-op, e o evento real que chegar depois cai na
   * máquina de estados como transição já feita.
   */
  public boolean reconcile(UUID orderId, String paymentStatus) {
    String eventId =
        UUID.nameUUIDFromBytes(("reconcile:" + orderId + ":" + paymentStatus).getBytes())
            .toString();
    return switch (paymentStatus) {
      case "COMPLETED" -> react(orderId, eventId, Order::onPaymentCompleted);
      case "FAILED" -> react(orderId, eventId, Order::onPaymentFailed);
      default -> false; // PENDING: ainda em andamento
    };
  }

  public Order cancel(UUID customerId, UUID orderId) {
    var order = owned(customerId, orders.lock(orderId).orElse(null), orderId);
    order.cancelByCustomer(clock.instant());
    publish(order);
    return order;
  }

  public Order ship(UUID orderId) {
    var order = locked(orderId);
    order.ship(clock.instant());
    publish(order);
    return order;
  }

  public Order deliver(UUID orderId) {
    var order = locked(orderId);
    order.deliver(clock.instant());
    publish(order);
    return order;
  }

  @Transactional(readOnly = true)
  public Order get(UUID customerId, UUID orderId) {
    return owned(customerId, orders.findById(orderId).orElse(null), orderId);
  }

  @Transactional(readOnly = true)
  public Order getAny(UUID orderId) {
    return orders.findById(orderId).orElseThrow(() -> notFound(orderId));
  }

  private Order locked(UUID orderId) {
    return orders.lock(orderId).orElseThrow(() -> notFound(orderId));
  }

  /** Pedido de outro cliente responde 404: não revela que existe. */
  private static Order owned(UUID customerId, Order order, UUID orderId) {
    if (order == null || !order.getCustomerId().equals(customerId)) {
      throw notFound(orderId);
    }
    return order;
  }

  private static NotFoundException notFound(UUID orderId) {
    return new NotFoundException("pedido " + orderId + " não encontrado");
  }

  private void publish(Order order) {
    orders.flush();
    for (var event : order.pullEvents()) {
      outbox.write(TOPIC, order.getId().toString(), OrderEvents.toAvro(order, event));
    }
  }
}
