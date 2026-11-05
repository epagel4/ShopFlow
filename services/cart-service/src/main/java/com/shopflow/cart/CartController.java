package com.shopflow.cart;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Size;
import java.net.URI;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** X-Customer-Id é injetado pelo gateway (sem autenticação nesta versão, ver ADR-0001). */
@RestController
@RequestMapping("/cart")
class CartController {

  static final String CUSTOMER = "X-Customer-Id";

  private final CartService cart;

  CartController(CartService cart) {
    this.cart = cart;
  }

  record SetQuantity(@Min(0) @Max(99) int quantity) {}

  @GetMapping
  CartService.Cart get(@RequestHeader(CUSTOMER) UUID customer) {
    return cart.get(customer);
  }

  @PutMapping("/items/{productId}")
  CartService.Cart setQuantity(
      @RequestHeader(CUSTOMER) UUID customer,
      @PathVariable UUID productId,
      @Valid @RequestBody SetQuantity body) {
    return cart.setQuantity(customer, productId, body.quantity());
  }

  @DeleteMapping("/items/{productId}")
  CartService.Cart remove(@RequestHeader(CUSTOMER) UUID customer, @PathVariable UUID productId) {
    return cart.remove(customer, productId);
  }

  @DeleteMapping
  ResponseEntity<Void> clear(@RequestHeader(CUSTOMER) UUID customer) {
    cart.clear(customer);
    return ResponseEntity.noContent().build();
  }

  @PostMapping("/checkout")
  ResponseEntity<OrderClient.Placed> checkout(
      @RequestHeader(CUSTOMER) UUID customer,
      @RequestHeader(value = "Idempotency-Key", required = false) @Size(max = 100) String key) {
    var placed = cart.checkout(customer, key);
    return ResponseEntity.created(URI.create("/orders/" + placed.id())).body(placed);
  }

  @ExceptionHandler({
    CartService.EmptyCartException.class,
    OrderClient.OrderRejectedException.class
  })
  ProblemDetail rejected(RuntimeException e) {
    var status =
        e instanceof OrderClient.OrderRejectedException
            ? HttpStatus.CONFLICT
            : HttpStatus.UNPROCESSABLE_ENTITY;
    return ProblemDetail.forStatusAndDetail(status, e.getMessage());
  }

  @ExceptionHandler(OrderClient.OrderUnavailableException.class)
  ProblemDetail orderDown(RuntimeException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, e.getMessage());
  }

  @ExceptionHandler(CartService.ProductNotFoundException.class)
  ProblemDetail notFound(RuntimeException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
  }

  @ExceptionHandler(CartService.ProductUnavailableException.class)
  ProblemDetail unavailable(RuntimeException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.UNPROCESSABLE_ENTITY, e.getMessage());
  }

  @ExceptionHandler({
    CatalogClient.CatalogUnavailableException.class,
    io.github.resilience4j.circuitbreaker.CallNotPermittedException.class,
    io.github.resilience4j.bulkhead.BulkheadFullException.class
  })
  ProblemDetail catalogDown(RuntimeException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, e.getMessage());
  }
}
