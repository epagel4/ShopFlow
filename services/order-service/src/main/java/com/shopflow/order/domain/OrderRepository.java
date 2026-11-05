package com.shopflow.order.domain;

import jakarta.persistence.LockModeType;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;

public interface OrderRepository extends JpaRepository<Order, UUID> {

  Optional<Order> findByIdempotencyKey(String idempotencyKey);

  /** Serializa reações concorrentes ao mesmo pedido (eventos de tópicos diferentes). */
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("select o from Order o where o.id = :id")
  Optional<Order> lock(UUID id);
}
