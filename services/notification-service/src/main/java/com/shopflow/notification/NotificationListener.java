package com.shopflow.notification;

import com.shopflow.contracts.order.CancellationReason;
import com.shopflow.contracts.order.OrderCancelled;
import com.shopflow.contracts.order.OrderCreated;
import com.shopflow.contracts.order.OrderPaid;
import com.shopflow.contracts.order.OrderShipped;
import com.shopflow.contracts.payment.PaymentRefunded;
import com.shopflow.kafka.ProcessedMessages;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Política P13: e-mail ao cliente nos marcos do pedido.
 *
 * <p>Entrega at-least-once: o eventId é registrado, o e-mail sai e a transação commita. Se o envio
 * falha, há rollback e retry (depois DLT). Se o commit falha depois do envio (raro), a reentrega
 * envia de novo. Duplicata de mensagem Kafka nunca gera e-mail duplicado.
 */
@Component
public class NotificationListener {

  private final ProcessedMessages processed;
  private final JdbcTemplate jdbc;
  private final JavaMailSender mail;
  private final String from;
  private final String recipientDomain;

  NotificationListener(
      ProcessedMessages processed,
      JdbcTemplate jdbc,
      JavaMailSender mail,
      @Value("${notification.from}") String from,
      @Value("${notification.recipient-domain}") String recipientDomain) {
    this.processed = processed;
    this.jdbc = jdbc;
    this.mail = mail;
    this.from = from;
    this.recipientDomain = recipientDomain;
  }

  @KafkaListener(topics = {"order.order", "payment.payment"})
  @Transactional
  public void on(ConsumerRecord<String, Object> record) {
    switch (record.value()) {
      case OrderCreated e ->
          once(
              e.getEventId(),
              () -> {
                jdbc.update(
                    "insert into order_customer (order_id, customer_id) values (?, ?)"
                        + " on conflict do nothing",
                    UUID.fromString(e.getOrderId()),
                    UUID.fromString(e.getCustomerId()));
                send(
                    e.getOrderId(),
                    e.getCustomerId(),
                    "Recebemos seu pedido",
                    "Total: %s. Avisaremos quando o pagamento for confirmado."
                        .formatted(brl(e.getTotalCents())));
              });
      case OrderPaid e ->
          once(
              e.getEventId(),
              () ->
                  send(
                      e.getOrderId(),
                      null,
                      "Pagamento confirmado",
                      "Seu pedido está sendo preparado."));
      case OrderShipped e ->
          once(
              e.getEventId(),
              () -> send(e.getOrderId(), null, "Pedido enviado", "Seu pedido saiu para entrega."));
      case OrderCancelled e ->
          once(
              e.getEventId(),
              () ->
                  send(
                      e.getOrderId(),
                      e.getCustomerId(), // v2 traz o cliente; v1 (null) cai no lookup
                      "Pedido cancelado",
                      "Motivo: " + reason(e.getReason()) + "."));
      case PaymentRefunded e ->
          once(
              e.getEventId(),
              () ->
                  send(
                      e.getOrderId(),
                      null,
                      "Estorno realizado",
                      "Devolvemos %s ao seu meio de pagamento."
                          .formatted(brl(e.getAmountCents()))));
      case null, default -> {} // eventos sem e-mail
    }
  }

  /** Efeito só na primeira entrega do evento (mesma transação do registro). */
  private void once(String eventId, Runnable effect) {
    if (processed.firstTime(eventId)) {
      effect.run();
    }
  }

  /** {@code customerId} nulo: o evento não traz o cliente e ele vem do read model local. */
  private void send(String orderId, String customerId, String subject, String body) {
    String to = customerId != null ? customerId : customerOf(orderId);
    var message = new SimpleMailMessage();
    message.setFrom(from);
    message.setTo(to + "@" + recipientDomain);
    message.setSubject("[ShopFlow] " + subject + " — pedido " + orderId.substring(0, 8));
    message.setText(body + "\n\nPedido: " + orderId);
    mail.send(message);
  }

  private String customerOf(String orderId) {
    var customer =
        jdbc.queryForList(
            "select customer_id from order_customer where order_id = ?",
            UUID.class,
            UUID.fromString(orderId));
    if (customer.isEmpty()) { // OrderCreated vem antes na mesma partição; ausência é anomalia → DLT
      throw new IllegalStateException("cliente desconhecido para o pedido " + orderId);
    }
    return customer.get(0).toString();
  }

  private static String reason(CancellationReason r) {
    return switch (r) {
      case OUT_OF_STOCK -> "produto sem estoque";
      case PAYMENT_FAILED -> "pagamento recusado";
      case RESERVATION_EXPIRED -> "prazo de pagamento expirou";
      case STOCK_UNAVAILABLE -> "estoque esgotado antes da confirmação";
      case CUSTOMER_REQUEST -> "cancelado a seu pedido";
      case OTHER -> "outro";
    };
  }

  private static String brl(long cents) {
    return "R$ %d,%02d".formatted(cents / 100, cents % 100);
  }
}
