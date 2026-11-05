package com.shopflow.payment;

import com.shopflow.contracts.payment.PaymentCompleted;
import com.shopflow.contracts.payment.PaymentFailed;
import com.shopflow.contracts.payment.PaymentRefunded;
import com.shopflow.kafka.OutboxWriter;
import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * A chamada ao gateway fica fora de transação, então a idempotência não pode depender de uma
 * marcação de "mensagem processada" no mesmo commit. Ela vem da chave de negócio (um pagamento por
 * pedido, unique em order_id) e da chave de idempotência do gateway:
 *
 * <ol>
 *   <li>tx 1: cria o pagamento PENDING (ou acha o existente);
 *   <li>chama o gateway com a chave {@code charge-<orderId>};
 *   <li>tx 2: grava o resultado e o evento na outbox, só se ainda estiver PENDING.
 * </ol>
 *
 * Queda entre 2 e 3: a reentrega acha PENDING, chama o gateway com a mesma chave, recebe o mesmo
 * resultado e conclui. Reentrega depois de 3: acha um estado final e não faz nada.
 */
@Service
class PaymentService {

  static final String TOPIC = "payment.payment";

  private final PaymentRepository payments;
  private final SimulatedGateway gateway;
  private final OutboxWriter outbox;
  private final TransactionTemplate tx;
  private final Clock clock;

  PaymentService(
      PaymentRepository payments,
      SimulatedGateway gateway,
      OutboxWriter outbox,
      TransactionTemplate tx,
      Clock clock) {
    this.payments = payments;
    this.gateway = gateway;
    this.outbox = outbox;
    this.tx = tx;
    this.clock = clock;
  }

  void charge(UUID orderId, long amountCents) {
    Payment payment =
        tx.execute(
            s ->
                payments
                    .findByOrderId(orderId)
                    .orElseGet(
                        () ->
                            payments.saveAndFlush(
                                Payment.pending(orderId, amountCents, clock.instant()))));
    if (payment.getStatus() != Payment.Status.PENDING) {
      return; // reentrega de um pedido já decidido
    }
    var result = gateway.charge("charge-" + orderId, payment.getAmountCents());
    tx.executeWithoutResult(
        s -> {
          var p = payments.lockByOrderId(orderId).orElseThrow();
          Instant now = clock.instant();
          if (result.approved() && p.complete(now)) {
            outbox.write(
                TOPIC,
                orderId.toString(),
                new PaymentCompleted(
                    id(), now, orderId.toString(), p.getId().toString(), p.getAmountCents()));
          } else if (!result.approved() && p.fail(result.reason(), now)) {
            outbox.write(
                TOPIC,
                orderId.toString(),
                new PaymentFailed(
                    id(), now, orderId.toString(), p.getId().toString(), result.reason()));
          }
        });
  }

  void refund(UUID orderId) {
    var payment =
        payments
            .findByOrderId(orderId)
            // RefundRequested só existe depois de PaymentCompleted: ausência é anomalia (retry/DLT)
            .orElseThrow(() -> new IllegalStateException("estorno sem pagamento: " + orderId));
    if (payment.getStatus() != Payment.Status.COMPLETED) {
      return; // já estornado
    }
    gateway.refund("refund-" + orderId, payment.getAmountCents());
    tx.executeWithoutResult(
        s -> {
          var p = payments.lockByOrderId(orderId).orElseThrow();
          Instant now = clock.instant();
          if (p.refund(now)) {
            outbox.write(
                TOPIC,
                orderId.toString(),
                new PaymentRefunded(
                    id(), now, orderId.toString(), p.getId().toString(), p.getAmountCents()));
          }
        });
  }

  Optional<Payment> find(UUID orderId) {
    return payments.findByOrderId(orderId);
  }

  private static String id() {
    return UUID.randomUUID().toString();
  }
}
