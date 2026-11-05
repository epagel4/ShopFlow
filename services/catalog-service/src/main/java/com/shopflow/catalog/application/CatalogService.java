package com.shopflow.catalog.application;

import com.shopflow.catalog.domain.Category;
import com.shopflow.catalog.domain.CategoryRepository;
import com.shopflow.catalog.domain.DomainException;
import com.shopflow.catalog.domain.NotFoundException;
import com.shopflow.catalog.domain.Product;
import com.shopflow.catalog.domain.ProductRepository;
import com.shopflow.catalog.domain.Seller;
import com.shopflow.catalog.domain.SellerRepository;
import com.shopflow.kafka.OutboxWriter;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@Transactional
public class CatalogService {

  static final String TOPIC = "catalog.product";

  private final SellerRepository sellers;
  private final CategoryRepository categories;
  private final ProductRepository products;
  private final OutboxWriter outbox;

  CatalogService(
      SellerRepository sellers,
      CategoryRepository categories,
      ProductRepository products,
      OutboxWriter outbox) {
    this.sellers = sellers;
    this.categories = categories;
    this.products = products;
    this.outbox = outbox;
  }

  public record NewProduct(
      String sku, String name, String description, UUID categoryId, long priceCents) {}

  public UUID registerSeller(String name, String email) {
    return sellers.saveAndFlush(new Seller(name, email)).getId();
  }

  public UUID createCategory(String name) {
    return categories.saveAndFlush(new Category(name)).getId();
  }

  public Product createProduct(UUID sellerId, NewProduct cmd) {
    if (!sellers.existsById(sellerId)) {
      throw new DomainException("vendedor " + sellerId + " não cadastrado");
    }
    Category category =
        categories
            .findById(cmd.categoryId())
            .orElseThrow(
                () -> new DomainException("categoria " + cmd.categoryId() + " não existe"));
    // flush antes do evento: a versão do agregado só é atribuída no flush
    Product product =
        products.saveAndFlush(
            Product.create(
                sellerId,
                cmd.sku(),
                cmd.name(),
                cmd.description(),
                category.getId(),
                cmd.priceCents()));
    outbox.write(TOPIC, product.getId().toString(), ProductEvents.created(product, category));
    return product;
  }

  public Product changePrice(UUID sellerId, UUID productId, long newPriceCents) {
    Product product = load(productId);
    product.requireOwner(sellerId);
    long oldPriceCents = product.getPriceCents();
    if (product.changePrice(newPriceCents)) {
      products.flush();
      outbox.write(TOPIC, productId.toString(), ProductEvents.priceChanged(product, oldPriceCents));
    }
    return product;
  }

  public Product discontinue(UUID sellerId, UUID productId) {
    Product product = load(productId);
    product.requireOwner(sellerId);
    if (product.discontinue()) {
      products.flush();
      outbox.write(TOPIC, productId.toString(), ProductEvents.discontinued(product));
    }
    return product;
  }

  @Transactional(readOnly = true)
  public Product get(UUID productId) {
    return load(productId);
  }

  private Product load(UUID productId) {
    return products
        .findById(productId)
        .orElseThrow(() -> new NotFoundException("produto " + productId + " não encontrado"));
  }
}
