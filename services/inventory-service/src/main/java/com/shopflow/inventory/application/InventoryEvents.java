package com.shopflow.inventory.application;

import com.shopflow.contracts.inventory.ReservationFailureReason;
import com.shopflow.contracts.inventory.ReservedItem;
import com.shopflow.contracts.inventory.StockCommitFailed;
import com.shopflow.contracts.inventory.StockCommitted;
import com.shopflow.contracts.inventory.StockReservationExpired;
import com.shopflow.contracts.inventory.StockReservationFailed;
import com.shopflow.contracts.inventory.StockReservationReleased;
import com.shopflow.contracts.inventory.StockReserved;
import com.shopflow.contracts.inventory.StockReturned;
import com.shopflow.inventory.domain.Reservation;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

final class InventoryEvents {

  private InventoryEvents() {}

  private static String id() {
    return UUID.randomUUID().toString();
  }

  static StockReserved reserved(Reservation r) {
    return StockReserved.newBuilder()
        .setEventId(id())
        .setOccurredAt(Instant.now())
        .setOrderId(r.getOrderId().toString())
        .setItems(
            r.getLines().stream()
                .map(l -> new ReservedItem(l.productId().toString(), l.quantity()))
                .toList())
        .setExpiresAt(r.getExpiresAt())
        .build();
  }

  static StockReservationFailed failed(Reservation r, List<UUID> blocking) {
    return StockReservationFailed.newBuilder()
        .setEventId(id())
        .setOccurredAt(Instant.now())
        .setOrderId(r.getOrderId().toString())
        .setReason(ReservationFailureReason.valueOf(r.getFailureReason().name()))
        .setProductIds(blocking.stream().map(UUID::toString).toList())
        .build();
  }

  static StockReservationReleased released(Reservation r) {
    return new StockReservationReleased(id(), Instant.now(), r.getOrderId().toString());
  }

  static StockReservationExpired expired(Reservation r) {
    return new StockReservationExpired(id(), Instant.now(), r.getOrderId().toString());
  }

  static StockCommitted committed(Reservation r) {
    return new StockCommitted(id(), Instant.now(), r.getOrderId().toString());
  }

  static StockReturned returned(Reservation r) {
    return new StockReturned(id(), Instant.now(), r.getOrderId().toString());
  }

  static StockCommitFailed commitFailed(Reservation r, List<UUID> blocking) {
    return new StockCommitFailed(
        id(),
        Instant.now(),
        r.getOrderId().toString(),
        blocking.stream().map(UUID::toString).toList());
  }
}
