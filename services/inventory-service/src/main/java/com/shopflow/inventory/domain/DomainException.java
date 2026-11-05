package com.shopflow.inventory.domain;

/** Regra de negócio violada (HTTP 422). */
public class DomainException extends RuntimeException {
  public DomainException(String message) {
    super(message);
  }
}
