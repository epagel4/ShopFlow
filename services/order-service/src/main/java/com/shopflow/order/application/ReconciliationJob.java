package com.shopflow.order.application;

import com.shopflow.order.domain.OrderRepository;
import com.shopflow.order.domain.OrderStatus;
import java.time.Clock;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Política P16: pedidos parados em RESERVED consultam o payment-service de forma síncrona.
 *
 * <p>Com outbox, eventos de pagamento não se perdem, só atrasam (Debezium ou Kafka fora do ar). A
 * reconciliação encurta esse atraso. Se o payment também estiver fora, o circuit breaker abre e o
 * job tenta de novo no próximo ciclo; no limite, a expiração da reserva (15 min) cancela o pedido.
 */
@Component
@ConditionalOnProperty(
    name = "order.reconciliation.enabled",
    havingValue = "true",
    matchIfMissing = true)
public class ReconciliationJob {

  private static final Logger log = LoggerFactory.getLogger(ReconciliationJob.class);
  private static final int BATCH = 50;

  private final OrderRepository orders;
  private final OrderService service;
  private final PaymentClient payments;
  private final Clock clock;
  private final Duration stuckAfter;

  ReconciliationJob(
      OrderRepository orders,
      OrderService service,
      PaymentClient payments,
      Clock clock,
      @Value("${order.reconciliation.stuck-after}") Duration stuckAfter) {
    this.orders = orders;
    this.service = service;
    this.payments = payments;
    this.clock = clock;
    this.stuckAfter = stuckAfter;
  }

  @Scheduled(fixedDelayString = "${order.reconciliation.interval}")
  public void run() {
    var stale =
        orders.findStale(
            OrderStatus.RESERVED, clock.instant().minus(stuckAfter), PageRequest.of(0, BATCH));
    for (var orderId : stale) {
      try {
        payments.status(orderId).ifPresent(status -> service.reconcile(orderId, status));
      } catch (RuntimeException e) { // payment fora: tenta no próximo ciclo
        log.warn("reconciliação de {} adiada: {}", orderId, e.getClass().getSimpleName());
      }
    }
  }
}
