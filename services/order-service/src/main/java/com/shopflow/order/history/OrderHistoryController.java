package com.shopflow.order.history;

import static org.springframework.data.mongodb.core.query.Criteria.where;
import static org.springframework.data.mongodb.core.query.Query.query;

import java.util.List;
import java.util.UUID;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

/**
 * Query do CQRS: "meus pedidos" vem do Mongo, não do Postgres de escrita. É eventualmente
 * consistente; um pedido recém-criado aparece depois que o evento passa por outbox → Kafka.
 */
@RestController
class OrderHistoryController {

  static final int LIMIT = 50;

  private final MongoTemplate mongo;

  OrderHistoryController(MongoTemplate mongo) {
    this.mongo = mongo;
  }

  // shortcut: só os 50 mais recentes, sem paginação; cursor por createdAt quando precisar
  @GetMapping("/orders")
  List<OrderHistory> mine(@RequestHeader("X-Customer-Id") UUID customerId) {
    var mine =
        query(where("customerId").is(customerId.toString()))
            .with(Sort.by(Sort.Direction.DESC, "createdAt"))
            .limit(LIMIT);
    return mongo.find(mine, OrderHistory.class);
  }
}
