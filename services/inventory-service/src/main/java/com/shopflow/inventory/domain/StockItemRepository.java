package com.shopflow.inventory.domain;

import jakarta.persistence.LockModeType;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;

public interface StockItemRepository extends JpaRepository<StockItem, UUID> {

  /** SELECT … FOR UPDATE em ordem de productId: reservas concorrentes não entram em deadlock. */
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("select s from StockItem s where s.productId in :ids order by s.productId")
  List<StockItem> lockAll(Collection<UUID> ids);
}
