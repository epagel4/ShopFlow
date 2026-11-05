package com.shopflow.catalog.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.UUID;
import org.junit.jupiter.api.Test;

class ProductTest {

  private final UUID seller = UUID.randomUUID();

  private Product product(long price) {
    return Product.create(seller, "SKU-1", "Cafeteira", null, UUID.randomUUID(), price);
  }

  @Test
  void rejectsNonPositivePrice() {
    assertThatThrownBy(() -> product(0)).isInstanceOf(DomainException.class);
    assertThatThrownBy(() -> product(1000).changePrice(-1)).isInstanceOf(DomainException.class);
  }

  @Test
  void samePriceIsNoChange() {
    var p = product(1000);
    assertThat(p.changePrice(1000)).isFalse();
    assertThat(p.changePrice(1500)).isTrue();
    assertThat(p.getPriceCents()).isEqualTo(1500);
  }

  @Test
  void discontinuedProductCannotChangePrice() {
    var p = product(1000);
    assertThat(p.discontinue()).isTrue();
    assertThat(p.discontinue()).isFalse();
    assertThatThrownBy(() -> p.changePrice(2000)).isInstanceOf(DomainException.class);
  }

  @Test
  void onlyOwnerMayChangeProduct() {
    var p = product(1000);
    p.requireOwner(seller);
    assertThatThrownBy(() -> p.requireOwner(UUID.randomUUID()))
        .isInstanceOf(ForbiddenException.class);
  }
}
