package com.shopflow.order.history;

import static org.springframework.data.mongodb.core.query.Criteria.where;
import static org.springframework.data.mongodb.core.query.Query.query;

import com.shopflow.contracts.order.OrderCancelled;
import com.shopflow.contracts.order.OrderCreated;
import com.shopflow.contracts.order.OrderDelivered;
import com.shopflow.contracts.order.OrderPaid;
import com.shopflow.contracts.order.OrderReserved;
import com.shopflow.contracts.order.OrderShipped;
import com.shopflow.contracts.order.RefundRequested;
import com.shopflow.contracts.payment.PaymentCompleted;
import com.shopflow.contracts.payment.PaymentFailed;
import com.shopflow.contracts.payment.PaymentRefunded;
import java.time.Instant;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.index.Index;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Lado de leitura do CQRS: consome os mesmos eventos da saga, num grupo de consumo próprio, e
 * mantém {@link OrderHistory} no Mongo. Falha aqui não atrasa a saga, e a projeção pode ser
 * reconstruída do zero zerando o offset do grupo {@code order-history}.
 *
 * <p>Idempotência: cada update só casa com o documento se o eventId ainda não está na timeline, e
 * aplica o efeito e o registro do eventId na mesma operação atômica do documento.
 */
@Component
@ConditionalOnProperty(name = "order.history.enabled", havingValue = "true", matchIfMissing = true)
class OrderHistoryProjection {

  private final MongoTemplate mongo;

  OrderHistoryProjection(MongoTemplate mongo) {
    this.mongo = mongo;
    mongo
        .indexOps(OrderHistory.COLLECTION)
        .createIndex(
            new Index().on("customerId", Sort.Direction.ASC).on("createdAt", Sort.Direction.DESC));
  }

  @KafkaListener(
      id = "order-history",
      groupId = "order-history",
      topics = {"order.order", "payment.payment"})
  void on(ConsumerRecord<String, Object> record) {
    switch (record.value()) {
      case OrderCreated e ->
          apply(
              e.getOrderId(),
              e.getEventId(),
              "OrderCreated",
              e.getOccurredAt(),
              u ->
                  u.set("customerId", e.getCustomerId())
                      .set("status", "CREATED")
                      .set("totalCents", e.getTotalCents())
                      .set("currency", e.getCurrency())
                      .set("createdAt", e.getOccurredAt())
                      .set(
                          "items",
                          e.getItems().stream()
                              .map(
                                  i ->
                                      new OrderHistory.Item(
                                          i.getProductId(), i.getQuantity(), i.getUnitPriceCents()))
                              .toList()));
      case OrderReserved e ->
          status(e.getOrderId(), e.getEventId(), "OrderReserved", e.getOccurredAt(), "RESERVED");
      case OrderPaid e ->
          status(e.getOrderId(), e.getEventId(), "OrderPaid", e.getOccurredAt(), "PAID");
      case OrderShipped e ->
          status(e.getOrderId(), e.getEventId(), "OrderShipped", e.getOccurredAt(), "SHIPPED");
      case OrderDelivered e ->
          status(e.getOrderId(), e.getEventId(), "OrderDelivered", e.getOccurredAt(), "DELIVERED");
      case OrderCancelled e ->
          apply(
              e.getOrderId(),
              e.getEventId(),
              "OrderCancelled",
              e.getOccurredAt(),
              u -> {
                u.set("status", "CANCELLED").set("cancelReason", e.getReason().name());
                if (e.getCustomerId() != null) { // v2; em v1 o cliente vem do OrderCreated
                  u.set("customerId", e.getCustomerId());
                }
              });
      case RefundRequested e ->
          payment(
              e.getOrderId(),
              e.getEventId(),
              "RefundRequested",
              e.getOccurredAt(),
              "REFUND_REQUESTED");
      case PaymentCompleted e ->
          payment(
              e.getOrderId(), e.getEventId(), "PaymentCompleted", e.getOccurredAt(), "COMPLETED");
      case PaymentFailed e ->
          payment(e.getOrderId(), e.getEventId(), "PaymentFailed", e.getOccurredAt(), "FAILED");
      case PaymentRefunded e ->
          payment(e.getOrderId(), e.getEventId(), "PaymentRefunded", e.getOccurredAt(), "REFUNDED");
      case null, default -> {}
    }
  }

  // shortcut: o status é o do último evento aplicado; um evento antigo reprocessado da DLT depois
  // de
  // eventos mais novos regride o status até o próximo evento. Guardar a versão do agregado no
  // evento
  // resolveria (como no search).
  private void status(String orderId, String eventId, String type, Instant at, String status) {
    apply(orderId, eventId, type, at, u -> u.set("status", status));
  }

  private void payment(String orderId, String eventId, String type, Instant at, String status) {
    apply(orderId, eventId, type, at, u -> u.set("paymentStatus", status));
  }

  private void apply(
      String orderId, String eventId, String type, Instant at, Consumer<Update> effect) {
    Query notYetApplied = query(where("_id").is(orderId).and("timeline.eventId").ne(eventId));
    var update = new Update();
    effect.accept(update);
    update
        .max("updatedAt", at)
        .push("timeline")
        .sort(Sort.by("at"))
        .each(new OrderHistory.Entry(eventId, type, at));
    try {
      mongo.upsert(notYetApplied, update, OrderHistory.COLLECTION);
    } catch (DuplicateKeyException e) {
      // o documento existe e não casou: ou o evento já foi aplicado (no-op abaixo) ou outro upsert
      // criou o documento entre a busca e a inserção (o update abaixo aplica)
      mongo.updateFirst(notYetApplied, update, OrderHistory.COLLECTION);
    }
  }
}
