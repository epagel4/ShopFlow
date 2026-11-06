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
import com.shopflow.order.domain.OrderStatus;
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
 * <p>Idempotência: o fato só entra se o eventId ainda não está na timeline. Ordem: o status só
 * avança (ver {@link Advance}), então eventos atrasados não o regridem.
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
                              .toList()),
              status(OrderStatus.CREATED));
      case OrderReserved e ->
          fact(
              e.getOrderId(),
              e.getEventId(),
              "OrderReserved",
              e.getOccurredAt(),
              status(OrderStatus.RESERVED));
      case OrderPaid e ->
          fact(
              e.getOrderId(),
              e.getEventId(),
              "OrderPaid",
              e.getOccurredAt(),
              status(OrderStatus.PAID));
      case OrderShipped e ->
          fact(
              e.getOrderId(),
              e.getEventId(),
              "OrderShipped",
              e.getOccurredAt(),
              status(OrderStatus.SHIPPED));
      case OrderDelivered e ->
          fact(
              e.getOrderId(),
              e.getEventId(),
              "OrderDelivered",
              e.getOccurredAt(),
              status(OrderStatus.DELIVERED));
      case OrderCancelled e ->
          apply(
              e.getOrderId(),
              e.getEventId(),
              "OrderCancelled",
              e.getOccurredAt(),
              u -> {
                if (e.getCustomerId() != null) { // v2; em v1 o cliente vem do OrderCreated
                  u.set("customerId", e.getCustomerId());
                }
              },
              status(OrderStatus.CANCELLED).also(u -> u.set("cancelReason", e.getReason().name())));
      case RefundRequested e ->
          fact(
              e.getOrderId(),
              e.getEventId(),
              "RefundRequested",
              e.getOccurredAt(),
              payment("REFUND_REQUESTED", 2));
      case PaymentCompleted e ->
          fact(
              e.getOrderId(),
              e.getEventId(),
              "PaymentCompleted",
              e.getOccurredAt(),
              payment("COMPLETED", 1));
      case PaymentFailed e ->
          fact(
              e.getOrderId(),
              e.getEventId(),
              "PaymentFailed",
              e.getOccurredAt(),
              payment("FAILED", 1));
      case PaymentRefunded e ->
          fact(
              e.getOrderId(),
              e.getEventId(),
              "PaymentRefunded",
              e.getOccurredAt(),
              payment("REFUNDED", 3));
      case null, default -> {}
    }
  }

  /**
   * Mudança de status que só avança: aplica se o rank atual for menor. Assim um evento antigo que
   * chega tarde (replay da DLT, ou outro tópico fora de ordem) entra na timeline sem regredir o
   * status.
   */
  record Advance(String field, String value, int rank, Consumer<Update> extra) {
    Advance also(Consumer<Update> more) {
      return new Advance(field, value, rank, extra.andThen(more));
    }
  }

  /** Ordem do enum = ordem da máquina de estados (garantido em OrderStateMachineTest). */
  static Advance status(OrderStatus status) {
    return new Advance("status", status.name(), status.ordinal(), u -> {});
  }

  /** Pagamento: COMPLETED|FAILED (1) → REFUND_REQUESTED (2) → REFUNDED (3). */
  static Advance payment(String status, int rank) {
    return new Advance("paymentStatus", status, rank, u -> {});
  }

  private void fact(String orderId, String eventId, String type, Instant at, Advance advance) {
    apply(orderId, eventId, type, at, u -> {}, advance);
  }

  /**
   * Dois passos, cada um idempotente: (1) registra o fato na timeline, só se o eventId é novo; (2)
   * avança o status, só se o rank é maior. Se o processo cair entre os dois, a reentrega pula o (1)
   * e refaz o (2).
   */
  private void apply(
      String orderId,
      String eventId,
      String type,
      Instant at,
      Consumer<Update> facts,
      Advance advance) {
    Query notYetApplied = query(where("_id").is(orderId).and("timeline.eventId").ne(eventId));
    var record = new Update();
    facts.accept(record);
    record
        .max("updatedAt", at)
        .push("timeline")
        .sort(Sort.by("at"))
        .each(new OrderHistory.Entry(eventId, type, at));
    try {
      mongo.upsert(notYetApplied, record, OrderHistory.COLLECTION);
    } catch (DuplicateKeyException e) {
      // o documento existe e não casou: ou o evento já foi aplicado (no-op abaixo) ou outro upsert
      // criou o documento entre a busca e a inserção (o update abaixo aplica)
      mongo.updateFirst(notYetApplied, record, OrderHistory.COLLECTION);
    }

    String rankField = advance.field() + "Rank";
    var forward = new Update().set(advance.field(), advance.value()).set(rankField, advance.rank());
    advance.extra().accept(forward);
    mongo.updateFirst(
        query(where("_id").is(orderId).and(rankField).not().gte(advance.rank())),
        forward,
        OrderHistory.COLLECTION);
  }
}
