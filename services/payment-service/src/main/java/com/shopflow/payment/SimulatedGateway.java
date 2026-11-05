package com.shopflow.payment;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Gateway de pagamento simulado, idempotente por chave como um gateway real: repetir a mesma chave
 * devolve o mesmo resultado, sem cobrar de novo.
 *
 * <ul>
 *   <li>recusa (resultado de negócio, vira PaymentFailed): taxa {@code decline-rate}, ou sempre que
 *       os centavos do valor terminam em 13;
 *   <li>erro técnico (exceção, vira retry e DLT): taxa {@code error-rate}, ou sempre que os
 *       centavos terminam em 99.
 * </ul>
 *
 * <p>shortcut: os resultados ficam em memória e se perdem no restart; um gateway real os guarda.
 */
@Component
class SimulatedGateway {

  record Result(boolean approved, String reason) {}

  static class GatewayUnavailableException extends RuntimeException {
    GatewayUnavailableException(String message) {
      super(message);
    }
  }

  private final Map<String, Result> results = new ConcurrentHashMap<>();
  private final double declineRate;
  private final double errorRate;
  private final Duration latency;

  SimulatedGateway(
      @Value("${payment.gateway.decline-rate}") double declineRate,
      @Value("${payment.gateway.error-rate}") double errorRate,
      @Value("${payment.gateway.latency}") Duration latency) {
    this.declineRate = declineRate;
    this.errorRate = errorRate;
    this.latency = latency;
  }

  Result charge(String idempotencyKey, long amountCents) {
    var previous = results.get(idempotencyKey);
    if (previous != null) {
      return previous;
    }
    simulateNetwork(amountCents);
    return results.computeIfAbsent(
        idempotencyKey,
        k ->
            amountCents % 100 == 13 || ThreadLocalRandom.current().nextDouble() < declineRate
                ? new Result(false, "cartão recusado pelo emissor")
                : new Result(true, null));
  }

  void refund(String idempotencyKey, long amountCents) {
    if (results.putIfAbsent(idempotencyKey, new Result(true, null)) == null) {
      simulateNetwork(amountCents);
    }
  }

  private void simulateNetwork(long amountCents) {
    try {
      Thread.sleep(latency);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    if (amountCents % 100 == 99 || ThreadLocalRandom.current().nextDouble() < errorRate) {
      throw new GatewayUnavailableException("gateway indisponível (simulado)");
    }
  }
}
