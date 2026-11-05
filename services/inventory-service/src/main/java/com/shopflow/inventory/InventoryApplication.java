package com.shopflow.inventory;

import java.time.Clock;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class InventoryApplication {

  public static void main(String[] args) {
    SpringApplication.run(InventoryApplication.class, args);
  }

  /** Injetado em vez de Instant.now(): os testes de expiração controlam o tempo. */
  @Bean
  Clock clock() {
    return Clock.systemUTC();
  }
}
