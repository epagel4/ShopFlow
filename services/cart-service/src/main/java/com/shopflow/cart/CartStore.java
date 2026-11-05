package com.shopflow.cart;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

/**
 * Carrinho em Redis.
 *
 * <ul>
 *   <li>{@code cart:<customerId>} (hash) com campos {@code <productId>:qty|price|ver|name|off};
 *   <li>{@code cart-index:<productId>} (set) com os clientes que têm o produto, para o recálculo
 *       por evento.
 * </ul>
 *
 * <p>Preço e disponibilidade só mudam via script Lua atômico condicionado à versão do produto:
 * evento duplicado ou atrasado não regride o carrinho, e a quantidade (campo separado) nunca é
 * sobrescrita por um recálculo concorrente.
 */
@Component
class CartStore {

  record Line(UUID productId, String name, int quantity, long unitPriceCents, boolean available) {}

  private static final RedisScript<Long> APPLY_IF_NEWER =
      RedisScript.of(new ClassPathResource("redis/apply-if-newer.lua"), Long.class);
  private static final List<String> FIELDS = List.of("qty", "price", "ver", "name", "off");

  private final StringRedisTemplate redis;
  private final Duration ttl;

  CartStore(StringRedisTemplate redis, @Value("${cart.ttl}") Duration ttl) {
    this.redis = redis;
    this.ttl = ttl;
  }

  private static String cartKey(UUID customer) {
    return "cart:" + customer;
  }

  private static String indexKey(UUID product) {
    return "cart-index:" + product;
  }

  void put(UUID customer, CatalogClient.ProductInfo product, int quantity) {
    String key = cartKey(customer);
    String pid = product.id().toString();
    redis.opsForHash().put(key, pid + ":qty", String.valueOf(quantity));
    redis.execute(
        APPLY_IF_NEWER,
        List.of(key),
        pid,
        String.valueOf(product.version()),
        "price",
        String.valueOf(product.priceCents()),
        "name",
        product.name(),
        "off",
        "0");
    redis.opsForSet().add(indexKey(product.id()), customer.toString());
    redis.expire(key, ttl);
  }

  void remove(UUID customer, UUID product) {
    redis
        .opsForHash()
        .delete(cartKey(customer), FIELDS.stream().map(f -> product + ":" + f).toArray());
    redis.opsForSet().remove(indexKey(product), customer.toString());
  }

  void clear(UUID customer) {
    read(customer)
        .forEach(l -> redis.opsForSet().remove(indexKey(l.productId()), customer.toString()));
    redis.delete(cartKey(customer));
  }

  /** Aplica campos em todos os carrinhos com o produto. @return carrinhos alterados. */
  int applyToAll(UUID product, long version, String... fieldValues) {
    var customers = redis.opsForSet().members(indexKey(product));
    if (customers == null) {
      return 0;
    }
    int changed = 0;
    for (String customer : customers) {
      var args = new ArrayList<String>(List.of(product.toString(), String.valueOf(version)));
      args.addAll(List.of(fieldValues));
      Long result =
          redis.execute(
              APPLY_IF_NEWER, List.of(cartKey(UUID.fromString(customer))), args.toArray());
      if (result != null && result == 1) {
        changed++;
      } else if (result != null && result == -1) { // carrinho expirou ou item saiu: limpa o índice
        redis.opsForSet().remove(indexKey(product), customer);
      }
    }
    return changed;
  }

  List<Line> read(UUID customer) {
    Map<Object, Object> raw = redis.opsForHash().entries(cartKey(customer));
    Map<String, Map<String, String>> byProduct = new TreeMap<>();
    raw.forEach(
        (k, v) -> {
          String[] parts = k.toString().split(":", 2);
          byProduct
              .computeIfAbsent(parts[0], x -> new java.util.HashMap<>())
              .put(parts[1], v.toString());
        });
    return byProduct.entrySet().stream()
        .filter(e -> e.getValue().containsKey("qty") && e.getValue().containsKey("price"))
        .map(
            e ->
                new Line(
                    UUID.fromString(e.getKey()),
                    e.getValue().get("name"),
                    Integer.parseInt(e.getValue().get("qty")),
                    Long.parseLong(e.getValue().get("price")),
                    !"1".equals(e.getValue().get("off"))))
        .toList();
  }
}
