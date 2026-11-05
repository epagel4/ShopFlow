package com.shopflow.catalog.domain;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import java.util.UUID;

@Entity
public class Seller {

  @Id private UUID id;
  private String name;
  private String email;

  protected Seller() {}

  public Seller(String name, String email) {
    this.id = UUID.randomUUID();
    this.name = name;
    this.email = email;
  }

  public UUID getId() {
    return id;
  }
}
