package com.shopflow.inventory.application;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Desligável para testes, que chamam {@link InventoryService#expireDue} com relógio controlado. */
@Component
@ConditionalOnProperty(
    name = "inventory.reservations.expiry-job.enabled",
    havingValue = "true",
    matchIfMissing = true)
class ReservationExpiryJob {

  private static final Logger log = LoggerFactory.getLogger(ReservationExpiryJob.class);
  private static final int BATCH = 100;

  private final InventoryService inventory;

  ReservationExpiryJob(InventoryService inventory) {
    this.inventory = inventory;
  }

  @Scheduled(fixedDelayString = "${inventory.reservations.expiry-check-interval}")
  void run() {
    int expired;
    int total = 0;
    do { // cada lote numa transação curta
      expired = inventory.expireDue(BATCH);
      total += expired;
    } while (expired == BATCH);
    if (total > 0) {
      log.info("{} reservas expiradas", total);
    }
  }
}
