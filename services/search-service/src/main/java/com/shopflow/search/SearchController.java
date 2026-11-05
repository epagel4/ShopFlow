package com.shopflow.search;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.PositiveOrZero;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
class SearchController {

  private final ProductIndex index;

  SearchController(ProductIndex index) {
    this.index = index;
  }

  /** Só produtos ativos. Preços em centavos. */
  @GetMapping("/search")
  ProductIndex.Page search(
      @RequestParam(required = false) String q,
      @RequestParam(required = false) String categoryId,
      @RequestParam(required = false) @PositiveOrZero Long minPriceCents,
      @RequestParam(required = false) @PositiveOrZero Long maxPriceCents,
      @RequestParam(defaultValue = "0") @Min(0) @Max(99) int page,
      @RequestParam(defaultValue = "20") @Min(1) @Max(100) int size) {
    return index.search(q, categoryId, minPriceCents, maxPriceCents, page, size);
  }
}
