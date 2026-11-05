package com.shopflow.inventory.domain;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class ReservationTest {

  final Instant t0 = Instant.parse("2026-01-01T10:00:00Z");
  final Duration ttl = Duration.ofMinutes(15);
  final UUID a = new UUID(0, 1);
  final UUID b = new UUID(0, 2);

  private Map<UUID, StockItem> stock(int qa, int qb) {
    var sa = StockItem.register(a, UUID.randomUUID());
    var sb = StockItem.register(b, UUID.randomUUID());
    if (qa > 0) sa.replenish(qa);
    if (qb > 0) sb.replenish(qb);
    return new TreeMap<>(Map.of(a, sa, b, sb));
  }

  @Test
  void allOrNothing() {
    var stock = stock(5, 1);
    var r = Reservation.reserve(UUID.randomUUID(), Map.of(a, 2, b, 2), stock, t0, ttl);
    assertThat(r.getStatus()).isEqualTo(Reservation.Status.REJECTED);
    assertThat(r.getFailureReason()).isEqualTo(Reservation.FailureReason.OUT_OF_STOCK);
    assertThat(r.blockingProducts(stock)).containsExactly(b);
    assertThat(stock.get(a).available()).isEqualTo(5); // nada reservado
  }

  @Test
  void unknownProductWinsAsReason() {
    var stock = stock(5, 0);
    var unknown = UUID.randomUUID();
    var r = Reservation.reserve(UUID.randomUUID(), Map.of(b, 1, unknown, 1), stock, t0, ttl);
    assertThat(r.getFailureReason()).isEqualTo(Reservation.FailureReason.UNKNOWN_PRODUCT);
    assertThat(r.blockingProducts(stock)).containsExactlyInAnyOrder(b, unknown);
  }

  @Test
  void expiresOnlyAtOrAfterTtl() {
    var stock = stock(5, 5);
    var r = Reservation.reserve(UUID.randomUUID(), Map.of(a, 3), stock, t0, ttl);
    assertThat(r.expire(stock, t0.plus(ttl).minusMillis(1))).isFalse();
    assertThat(stock.get(a).available()).isEqualTo(2);
    assertThat(r.expire(stock, t0.plus(ttl))).isTrue();
    assertThat(stock.get(a).available()).isEqualTo(5);
    assertThat(r.expire(stock, t0.plus(ttl))).isFalse(); // idempotente
  }

  @Test
  void commitThenReleaseReturnsToShelf() {
    var stock = stock(5, 5);
    var r = Reservation.reserve(UUID.randomUUID(), Map.of(a, 2), stock, t0, ttl);
    assertThat(r.commit(stock)).isTrue();
    assertThat(stock.get(a).getOnHand()).isEqualTo(3);
    assertThat(stock.get(a).getReserved()).isZero();
    assertThat(r.release(stock)).isEqualTo(Reservation.ReleaseOutcome.RETURNED);
    assertThat(stock.get(a).getOnHand()).isEqualTo(5);
    assertThat(r.release(stock)).isEqualTo(Reservation.ReleaseOutcome.NOTHING);
  }

  @Test
  void expiredReservationCannotBeCommittedOrReleased() {
    var stock = stock(5, 5);
    var r = Reservation.reserve(UUID.randomUUID(), Map.of(a, 2), stock, t0, ttl);
    r.expire(stock, t0.plus(ttl));
    assertThat(r.commit(stock)).isFalse();
    assertThat(r.release(stock)).isEqualTo(Reservation.ReleaseOutcome.NOTHING);
    assertThat(stock.get(a).available()).isEqualTo(5);
  }

  @Test
  void expiredReservationIsRecommittedOnlyIfStockRemains() {
    var stock = stock(5, 5);
    var r = Reservation.reserve(UUID.randomUUID(), Map.of(a, 3), stock, t0, ttl);
    r.expire(stock, t0.plus(ttl));
    assertThat(r.recommitAfterExpiry(stock)).isTrue();
    assertThat(r.getStatus()).isEqualTo(Reservation.Status.COMMITTED);
    assertThat(stock.get(a).getOnHand()).isEqualTo(2);
    assertThat(stock.get(a).getReserved()).isZero();

    var other = Reservation.reserve(UUID.randomUUID(), Map.of(a, 2), stock, t0, ttl);
    other.expire(stock, t0.plus(ttl));
    Reservation.reserve(UUID.randomUUID(), Map.of(a, 1), stock, t0, ttl); // sobra 1 < 2
    assertThat(other.recommitAfterExpiry(stock)).isFalse();
    assertThat(other.getStatus()).isEqualTo(Reservation.Status.EXPIRED);
    assertThat(stock.get(a).getReserved()).isEqualTo(1);
  }
}
