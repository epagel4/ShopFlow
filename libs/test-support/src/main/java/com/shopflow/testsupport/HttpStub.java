package com.shopflow.testsupport;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Servidor HTTP de teste (JDK, sem dependências) que faz papel de outro serviço. Rotas registradas
 * depois têm prioridade, então um teste pode sobrescrever o comportamento padrão. Toda requisição
 * fica gravada em {@link #requests}.
 */
public final class HttpStub implements AutoCloseable {

  public record Request(
      String method, String path, String query, Map<String, String> headers, String body) {
    public String header(String name) {
      return headers.get(name.toLowerCase());
    }
  }

  public record Response(int status, String body, long delayMs) {
    public static Response json(int status, String body) {
      return new Response(status, body, 0);
    }
  }

  private record Route(String method, String pathPrefix, Function<Request, Response> handler) {}

  private final HttpServer server;
  private final List<Route> routes = new CopyOnWriteArrayList<>();
  public final List<Request> requests = new CopyOnWriteArrayList<>();

  private HttpStub(HttpServer server) {
    this.server = server;
  }

  public static HttpStub start() {
    try {
      var server = HttpServer.create(new InetSocketAddress("0.0.0.0", 0), 0);
      var stub = new HttpStub(server);
      server.createContext("/", stub::handle);
      server.setExecutor(Executors.newCachedThreadPool());
      server.start();
      return stub;
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  public HttpStub on(String method, String pathPrefix, Function<Request, Response> handler) {
    routes.add(0, new Route(method, pathPrefix, handler));
    return this;
  }

  public int port() {
    return server.getAddress().getPort();
  }

  public String url() {
    return "http://localhost:" + port();
  }

  private void handle(HttpExchange ex) throws IOException {
    var headers =
        ex.getRequestHeaders().entrySet().stream()
            .collect(Collectors.toMap(e -> e.getKey().toLowerCase(), e -> e.getValue().get(0)));
    var request =
        new Request(
            ex.getRequestMethod(),
            ex.getRequestURI().getPath(),
            ex.getRequestURI().getQuery(),
            headers,
            new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
    requests.add(request);
    var response =
        routes.stream()
            .filter(
                r ->
                    r.method().equals(request.method())
                        && request.path().startsWith(r.pathPrefix()))
            .findFirst()
            .map(r -> r.handler().apply(request))
            .orElse(Response.json(404, "{}"));
    if (response.delayMs() > 0) {
      try {
        Thread.sleep(response.delayMs());
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    byte[] body = response.body().getBytes(StandardCharsets.UTF_8);
    ex.getResponseHeaders().add("Content-Type", "application/json");
    ex.sendResponseHeaders(response.status(), body.length == 0 ? -1 : body.length);
    if (body.length > 0) {
      ex.getResponseBody().write(body);
    }
    ex.close();
  }

  @Override
  public void close() {
    server.stop(0);
  }
}
