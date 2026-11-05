package com.shopflow.cart;

import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
class CartService {

  static class ProductNotFoundException extends RuntimeException {
    ProductNotFoundException(UUID id) {
      super("produto " + id + " não existe");
    }
  }

  static class ProductUnavailableException extends RuntimeException {
    ProductUnavailableException(UUID id) {
      super("produto " + id + " não está à venda");
    }
  }

  record CartLine(
      UUID productId,
      String name,
      int quantity,
      long unitPriceCents,
      long subtotalCents,
      boolean available) {}

  /** Total ignora itens indisponíveis: eles ficam visíveis, mas não entram no checkout. */
  record Cart(List<CartLine> items, long totalCents) {}

  static class EmptyCartException extends RuntimeException {
    EmptyCartException() {
      super("carrinho sem itens disponíveis");
    }
  }

  private final CartStore store;
  private final CatalogClient catalog;
  private final OrderClient orders;

  CartService(CartStore store, CatalogClient catalog, OrderClient orders) {
    this.store = store;
    this.catalog = catalog;
    this.orders = orders;
  }

  /**
   * Cria o pedido com os itens disponíveis. O carrinho só é limpo ao consumir OrderCreated, então
   * repetir com a mesma Idempotency-Key antes disso devolve o mesmo pedido.
   */
  OrderClient.Placed checkout(UUID customer, String idempotencyKey) {
    var items =
        get(customer).items().stream()
            .filter(CartLine::available)
            .map(
                l ->
                    new OrderClient.PlaceItem(
                        l.productId(), l.name(), l.quantity(), l.unitPriceCents()))
            .toList();
    if (items.isEmpty()) {
      throw new EmptyCartException();
    }
    // shortcut: sem Idempotency-Key do cliente não há proteção contra checkout duplicado
    String key = idempotencyKey != null ? idempotencyKey : UUID.randomUUID().toString();
    return orders.place(customer, key, items);
  }

  /** Política: OrderCreated tira do carrinho só os produtos que entraram no pedido. */
  void removeOrdered(UUID customer, List<UUID> productIds) {
    productIds.forEach(p -> store.remove(customer, p));
  }

  Cart get(UUID customer) {
    var lines =
        store.read(customer).stream()
            .map(
                l ->
                    new CartLine(
                        l.productId(),
                        l.name(),
                        l.quantity(),
                        l.unitPriceCents(),
                        l.unitPriceCents() * l.quantity(),
                        l.available()))
            .toList();
    long total =
        lines.stream().filter(CartLine::available).mapToLong(CartLine::subtotalCents).sum();
    return new Cart(lines, total);
  }

  /** Quantidade 0 remove. Sempre consulta o catálogo: preço e status vêm da fonte. */
  Cart setQuantity(UUID customer, UUID productId, int quantity) {
    if (quantity == 0) {
      store.remove(customer, productId);
      return get(customer);
    }
    var product =
        catalog.find(productId).orElseThrow(() -> new ProductNotFoundException(productId));
    if (!product.active()) {
      throw new ProductUnavailableException(productId);
    }
    store.put(customer, product, quantity);
    return get(customer);
  }

  Cart remove(UUID customer, UUID productId) {
    store.remove(customer, productId);
    return get(customer);
  }

  void clear(UUID customer) {
    store.clear(customer);
  }
}
