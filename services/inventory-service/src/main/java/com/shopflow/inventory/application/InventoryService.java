package com.shopflow.inventory.application;

import com.shopflow.inventory.domain.DomainException;
import com.shopflow.inventory.domain.NotFoundException;
import com.shopflow.inventory.domain.Reservation;
import com.shopflow.inventory.domain.ReservationRepository;
import com.shopflow.inventory.domain.StockItem;
import com.shopflow.inventory.domain.StockItemRepository;
import com.shopflow.kafka.OutboxWriter;
import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Ordem de locks em todo o serviço: reserva → itens de estoque (em ordem de productId). A reserva
 * nova só trava itens de estoque. Nenhum caminho trava na ordem inversa, então não há ciclo.
 */
@Service
@Transactional
public class InventoryService {

  static final String TOPIC = "inventory.stock";

  private final StockItemRepository stock;
  private final ReservationRepository reservations;
  private final OutboxWriter outbox;
  private final Clock clock;
  private final Duration ttl;

  InventoryService(
      StockItemRepository stock,
      ReservationRepository reservations,
      OutboxWriter outbox,
      Clock clock,
      @Value("${inventory.reservations.ttl}") Duration ttl) {
    this.stock = stock;
    this.reservations = reservations;
    this.outbox = outbox;
    this.clock = clock;
    this.ttl = ttl;
  }

  /** Política P3: todo produto novo ganha um item de estoque zerado. Idempotente. */
  public void registerProduct(UUID productId, UUID sellerId) {
    if (!stock.existsById(productId)) {
      stock.save(StockItem.register(productId, sellerId));
    }
  }

  public StockItem replenish(UUID sellerId, UUID productId, int quantity) {
    var item =
        stock.lockAll(java.util.List.of(productId)).stream()
            .findFirst()
            .orElseThrow(
                () -> new NotFoundException("produto " + productId + " sem estoque cadastrado"));
    item.requireOwner(sellerId);
    item.replenish(quantity);
    return item;
  }

  /**
   * Reserva tudo-ou-nada. Repetir para o mesmo pedido devolve a reserva existente sem novo evento.
   */
  public Reservation reserve(UUID orderId, Map<UUID, Integer> items) {
    if (items.isEmpty() || items.values().stream().anyMatch(q -> q == null || q <= 0)) {
      throw new DomainException("itens e quantidades positivas são obrigatórios");
    }
    Optional<Reservation> existing = reservations.findById(orderId);
    if (existing.isPresent()) {
      return existing.get();
    }
    var sorted = new TreeMap<>(items);
    Map<UUID, StockItem> locked = lock(sorted.keySet());
    var reservation = Reservation.reserve(orderId, sorted, locked, clock.instant(), ttl);
    reservations.save(reservation);
    if (reservation.getStatus() == Reservation.Status.ACTIVE) {
      outbox.write(TOPIC, orderId.toString(), InventoryEvents.reserved(reservation));
    } else {
      outbox.write(
          TOPIC,
          orderId.toString(),
          InventoryEvents.failed(reservation, reservation.blockingProducts(locked)));
    }
    return reservation;
  }

  /** Compensação (pedido cancelado). Idempotente: estados terminais viram no-op. */
  public Reservation.ReleaseOutcome release(UUID orderId) {
    var reservation = reservations.lock(orderId);
    if (reservation.isEmpty()) {
      return Reservation.ReleaseOutcome.NOTHING;
    }
    var r = reservation.get();
    var outcome = r.release(lock(r.productIds()));
    switch (outcome) {
      case RELEASED -> outbox.write(TOPIC, orderId.toString(), InventoryEvents.released(r));
      case RETURNED -> outbox.write(TOPIC, orderId.toString(), InventoryEvents.returned(r));
      case NOTHING -> {}
    }
    return outcome;
  }

  public enum CommitOutcome {
    COMMITTED,
    /** Já baixada (reentrega) ou já devolvida: nada a fazer. */
    ALREADY_DONE,
    /** Reserva expirada e sem saldo: StockCommitFailed, o pedido será cancelado e estornado. */
    FAILED,
    /** Reserva recusada ou liberada: o pedido já foi cancelado, nada a fazer. */
    NOT_APPLICABLE
  }

  /**
   * Pedido pago: a reserva vira baixa. Se a reserva expirou antes do pagamento chegar, tenta
   * reservar e baixar de novo; sem saldo, publica StockCommitFailed para o order compensar.
   */
  public CommitOutcome commit(UUID orderId) {
    var r =
        reservations
            .lock(orderId)
            .orElseThrow(() -> new IllegalStateException("pedido pago sem reserva: " + orderId));
    var stock = lock(r.productIds());
    if (r.commit(stock) || r.recommitAfterExpiry(stock)) {
      outbox.write(TOPIC, orderId.toString(), InventoryEvents.committed(r));
      return CommitOutcome.COMMITTED;
    }
    return switch (r.getStatus()) {
      case COMMITTED, RETURNED -> CommitOutcome.ALREADY_DONE;
      case EXPIRED -> {
        outbox.write(
            TOPIC, orderId.toString(), InventoryEvents.commitFailed(r, r.blockingProducts(stock)));
        yield CommitOutcome.FAILED;
      }
      default -> CommitOutcome.NOT_APPLICABLE;
    };
  }

  /** Expira até {@code batch} reservas vencidas. @return quantas expirou. */
  public int expireDue(int batch) {
    var now = clock.instant();
    var due = reservations.lockDue(Reservation.Status.ACTIVE, now, PageRequest.of(0, batch));
    int expired = 0;
    for (var r : due) {
      if (r.expire(lock(r.productIds()), now)) {
        outbox.write(TOPIC, r.getOrderId().toString(), InventoryEvents.expired(r));
        expired++;
      }
    }
    return expired;
  }

  @Transactional(readOnly = true)
  public StockItem get(UUID productId) {
    return stock
        .findById(productId)
        .orElseThrow(
            () -> new NotFoundException("produto " + productId + " sem estoque cadastrado"));
  }

  @Transactional(readOnly = true)
  public Map<UUID, Integer> availability(Collection<UUID> productIds) {
    return stock.findAllById(productIds).stream()
        .collect(Collectors.toMap(StockItem::getProductId, StockItem::available));
  }

  @Transactional(readOnly = true)
  public Reservation reservation(UUID orderId) {
    return reservations
        .findById(orderId)
        .orElseThrow(() -> new NotFoundException("reserva do pedido " + orderId + " não existe"));
  }

  private Map<UUID, StockItem> lock(Collection<UUID> productIds) {
    return stock.lockAll(productIds).stream()
        .collect(Collectors.toMap(StockItem::getProductId, Function.identity()));
  }
}
