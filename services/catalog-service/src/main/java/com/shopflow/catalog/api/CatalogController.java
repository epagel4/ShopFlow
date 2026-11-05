package com.shopflow.catalog.api;

import com.shopflow.catalog.application.CatalogService;
import com.shopflow.catalog.application.CatalogService.NewProduct;
import com.shopflow.catalog.domain.Product;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import java.net.URI;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

/** X-Seller-Id é injetado pelo gateway (sem autenticação nesta versão, ver ADR-0001). */
@RestController
class CatalogController {

  static final String SELLER = "X-Seller-Id";

  private final CatalogService catalog;

  CatalogController(CatalogService catalog) {
    this.catalog = catalog;
  }

  record NewSeller(@NotBlank @Size(max = 200) String name, @NotBlank @Email String email) {}

  record NewCategory(@NotBlank @Size(max = 100) String name) {}

  record NewProductRequest(
      @NotBlank @Size(max = 64) String sku,
      @NotBlank @Size(max = 200) String name,
      @Size(max = 5000) String description,
      @NotNull UUID categoryId,
      @Positive long priceCents) {}

  record PriceChange(@Positive long priceCents) {}

  record IdResponse(UUID id) {}

  record ProductView(
      UUID id,
      UUID sellerId,
      String sku,
      String name,
      String description,
      UUID categoryId,
      long priceCents,
      String currency,
      String status,
      long version) {

    static ProductView of(Product p) {
      return new ProductView(
          p.getId(),
          p.getSellerId(),
          p.getSku(),
          p.getName(),
          p.getDescription(),
          p.getCategoryId(),
          p.getPriceCents(),
          "BRL",
          p.getStatus().name(),
          p.getVersion());
    }
  }

  @PostMapping("/sellers")
  ResponseEntity<IdResponse> registerSeller(@Valid @RequestBody NewSeller body) {
    UUID id = catalog.registerSeller(body.name(), body.email());
    return ResponseEntity.created(URI.create("/sellers/" + id)).body(new IdResponse(id));
  }

  @PostMapping("/categories")
  ResponseEntity<IdResponse> createCategory(@Valid @RequestBody NewCategory body) {
    UUID id = catalog.createCategory(body.name());
    return ResponseEntity.created(URI.create("/categories/" + id)).body(new IdResponse(id));
  }

  @PostMapping("/products")
  ResponseEntity<ProductView> createProduct(
      @RequestHeader(SELLER) UUID sellerId, @Valid @RequestBody NewProductRequest body) {
    Product p =
        catalog.createProduct(
            sellerId,
            new NewProduct(
                body.sku(), body.name(), body.description(), body.categoryId(), body.priceCents()));
    return ResponseEntity.created(URI.create("/products/" + p.getId())).body(ProductView.of(p));
  }

  @GetMapping("/products/{id}")
  ProductView get(@PathVariable UUID id) {
    return ProductView.of(catalog.get(id));
  }

  @PatchMapping("/products/{id}/price")
  ProductView changePrice(
      @RequestHeader(SELLER) UUID sellerId,
      @PathVariable UUID id,
      @Valid @RequestBody PriceChange body) {
    return ProductView.of(catalog.changePrice(sellerId, id, body.priceCents()));
  }

  @PostMapping("/products/{id}/discontinue")
  ProductView discontinue(@RequestHeader(SELLER) UUID sellerId, @PathVariable UUID id) {
    return ProductView.of(catalog.discontinue(sellerId, id));
  }
}
