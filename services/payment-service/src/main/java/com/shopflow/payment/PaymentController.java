package com.shopflow.payment;

import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** Consulta usada pela reconciliação do order-service e pela agregação no gateway. */
@RestController
class PaymentController {

  private final PaymentService payments;

  PaymentController(PaymentService payments) {
    this.payments = payments;
  }

  record PaymentView(
      UUID paymentId, UUID orderId, String status, long amountCents, String failureReason) {}

  @GetMapping("/payments/{orderId}")
  PaymentView get(@PathVariable UUID orderId) {
    return payments
        .find(orderId)
        .map(
            p ->
                new PaymentView(
                    p.getId(),
                    p.getOrderId(),
                    p.getStatus().name(),
                    p.getAmountCents(),
                    p.getFailureReason()))
        .orElseThrow(
            () -> new ResponseStatusException(HttpStatus.NOT_FOUND, "sem pagamento para o pedido"));
  }
}
