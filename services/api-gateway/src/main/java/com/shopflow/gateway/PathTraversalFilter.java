package com.shopflow.gateway;

import java.util.Locale;
import java.util.regex.Pattern;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

/**
 * Recusa caminhos com "..", ou com ".", "/" e "\" codificados, antes do roteamento. Sem isso,
 * {@code /api/stock/../availability} casa com a rota pública /api/stock/** e chega ao serviço como
 * {@code /stock/../availability}, que o Tomcat normaliza para o endpoint interno /availability.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
class PathTraversalFilter implements WebFilter {

  private static final Pattern DOT_SEGMENT = Pattern.compile("(^|/)\\.{1,2}(/|$)");

  @Override
  public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
    String raw = exchange.getRequest().getURI().getRawPath();
    String lower = raw.toLowerCase(Locale.ROOT);
    if (DOT_SEGMENT.matcher(raw).find()
        || lower.contains("%2e")
        || lower.contains("%2f")
        || lower.contains("%5c")
        || raw.contains("\\")) {
      exchange.getResponse().setStatusCode(HttpStatus.BAD_REQUEST);
      return exchange.getResponse().setComplete();
    }
    return chain.filter(exchange);
  }
}
