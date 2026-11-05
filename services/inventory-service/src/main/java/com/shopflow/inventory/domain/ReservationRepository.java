package com.shopflow.inventory.domain;

import jakarta.persistence.LockModeType;
import jakarta.persistence.QueryHint;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.jpa.repository.QueryHints;

public interface ReservationRepository extends JpaRepository<Reservation, UUID> {

  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("select r from Reservation r where r.orderId = :orderId")
  Optional<Reservation> lock(UUID orderId);

  /** Vencidas, com SKIP LOCKED (-2): várias instâncias do job dividem o trabalho sem bloquear. */
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @QueryHints(@QueryHint(name = "jakarta.persistence.lock.timeout", value = "-2"))
  @Query(
      "select r from Reservation r where r.status = :status and r.expiresAt <= :now"
          + " order by r.expiresAt")
  List<Reservation> lockDue(Reservation.Status status, Instant now, Pageable page);
}
