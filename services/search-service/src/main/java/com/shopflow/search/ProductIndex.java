package com.shopflow.search;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch._types.VersionType;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.core.search.Hit;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Objects;
import java.util.function.UnaryOperator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Read model de produtos. Idempotência por versionamento externo do ES: cada escrita leva a versão
 * do agregado, e o ES recusa (409) versão menor ou igual à atual. Evento duplicado ou atrasado vira
 * no-op, sem tabela de mensagens processadas.
 */
@Component
public class ProductIndex {

  static final String INDEX = "products";
  private static final Logger log = LoggerFactory.getLogger(ProductIndex.class);

  private final ElasticsearchClient client;

  ProductIndex(ElasticsearchClient client) throws IOException {
    this.client = client;
    createIndexIfMissing();
  }

  public record Page(long total, List<ProductDocument> items) {}

  void put(ProductDocument doc, long version) throws IOException {
    try {
      client.index(
          i ->
              i.index(INDEX)
                  .id(doc.id())
                  .document(doc)
                  .version(version)
                  .versionType(VersionType.External));
    } catch (ElasticsearchException e) {
      if (e.status() != 409) {
        throw e;
      }
      log.info("produto {} versão {} já aplicada; evento ignorado", doc.id(), version);
    }
  }

  /** Mudança parcial: lê, aplica e regrava com a versão do evento. */
  void apply(String id, UnaryOperator<ProductDocument> change, long version) throws IOException {
    var current = client.get(g -> g.index(INDEX).id(id), ProductDocument.class);
    if (!current.found()) {
      // retry e, se persistir, DLT; reprocessável depois que o ProductCreated chegar
      throw new IllegalStateException("produto " + id + " ainda não indexado");
    }
    if (current.version() != null && current.version() >= version) {
      log.info("produto {} já na versão {} >= {}; evento ignorado", id, current.version(), version);
      return;
    }
    put(change.apply(current.source()), version);
  }

  public Page search(
      String q, String categoryId, Long minPrice, Long maxPrice, int page, int size) {
    try {
      SearchResponse<ProductDocument> resp =
          client.search(
              s ->
                  s.index(INDEX)
                      .from(page * size)
                      .size(size)
                      .query(
                          query ->
                              query.bool(
                                  b -> {
                                    b.filter(f -> f.term(t -> t.field("status").value("ACTIVE")));
                                    if (q != null && !q.isBlank()) {
                                      b.must(
                                          m ->
                                              m.multiMatch(
                                                  mm ->
                                                      mm.query(q)
                                                          .fields(
                                                              "name^3",
                                                              "description",
                                                              "categoryName")));
                                    }
                                    if (categoryId != null) {
                                      b.filter(
                                          f ->
                                              f.term(t -> t.field("categoryId").value(categoryId)));
                                    }
                                    if (minPrice != null || maxPrice != null) {
                                      b.filter(
                                          f ->
                                              f.range(
                                                  r ->
                                                      r.number(
                                                          n -> {
                                                            n.field("priceCents");
                                                            if (minPrice != null) {
                                                              n.gte(minPrice.doubleValue());
                                                            }
                                                            if (maxPrice != null) {
                                                              n.lte(maxPrice.doubleValue());
                                                            }
                                                            return n;
                                                          })));
                                    }
                                    return b;
                                  })),
              ProductDocument.class);
      long total = resp.hits().total() == null ? 0 : resp.hits().total().value();
      return new Page(
          total, resp.hits().hits().stream().map(Hit::source).filter(Objects::nonNull).toList());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private void createIndexIfMissing() throws IOException {
    if (client.indices().exists(e -> e.index(INDEX)).value()) {
      return;
    }
    try (var mapping = getClass().getResourceAsStream("/es/products.json")) {
      client.indices().create(c -> c.index(INDEX).withJson(mapping));
    } catch (ElasticsearchException e) {
      // outra instância criou primeiro
      if (!"resource_already_exists_exception".equals(e.error().type())) {
        throw e;
      }
    }
  }
}
