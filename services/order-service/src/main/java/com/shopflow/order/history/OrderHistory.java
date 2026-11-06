package com.shopflow.order.history;

import java.time.Instant;
import java.util.List;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

/**
 * Read model "histórico do cliente" (política P14): um documento por pedido, desnormalizado para a
 * tela de "meus pedidos". Montado só a partir de eventos; nunca é fonte de verdade.
 *
 * <p>Campos podem estar nulos por um instante: um evento de pagamento pode chegar antes do {@code
 * OrderCreated}, porque vem de outro tópico.
 */
@Document(OrderHistory.COLLECTION)
public record OrderHistory(
    @Id String orderId,
    String customerId,
    String status,
    String cancelReason,
    String paymentStatus,
    Long totalCents,
    String currency,
    List<Item> items,
    Instant createdAt,
    Instant updatedAt,
    List<Entry> timeline) {

  static final String COLLECTION = "order_history";

  public record Item(String productId, int quantity, long unitPriceCents) {}

  /** Um fato da linha do tempo; {@code eventId} é a chave de idempotência da projeção. */
  public record Entry(String eventId, String type, Instant at) {}
}
