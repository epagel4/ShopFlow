package com.shopflow.testsupport;

import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.ToxiproxyContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.elasticsearch.ElasticsearchContainer;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Containers com as mesmas imagens e aliases de rede do compose.yaml, para que configs reais (ex.:
 * conectores Debezium em infra/debezium) funcionem sem alteração nos testes.
 */
public final class Containers {

  public static final Network NETWORK = Network.newNetwork();
  private static final HttpClient HTTP = HttpClient.newHttpClient();

  private Containers() {}

  public static KafkaContainer kafka() {
    return new KafkaContainer("apache/kafka:3.8.0")
        .withNetwork(NETWORK)
        .withNetworkAliases("kafka")
        .withListener("kafka:19092");
  }

  public static GenericContainer<?> schemaRegistry(KafkaContainer kafka) {
    return new GenericContainer<>("confluentinc/cp-schema-registry:7.7.1")
        .withNetwork(NETWORK)
        .withNetworkAliases("schema-registry")
        .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
        .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:19092")
        .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
        .withEnv("SCHEMA_REGISTRY_SCHEMA_COMPATIBILITY_LEVEL", "backward")
        .withExposedPorts(8081)
        .dependsOn(kafka)
        .waitingFor(Wait.forHttp("/subjects").withStartupTimeout(Duration.ofMinutes(2)));
  }

  public static GenericContainer<?> debezium(KafkaContainer kafka) {
    return new GenericContainer<>("quay.io/debezium/connect:2.7.3.Final")
        .withNetwork(NETWORK)
        .withEnv("BOOTSTRAP_SERVERS", "kafka:19092")
        .withEnv("GROUP_ID", "test-connect")
        .withEnv("CONFIG_STORAGE_TOPIC", "_connect_configs")
        .withEnv("OFFSET_STORAGE_TOPIC", "_connect_offsets")
        .withEnv("STATUS_STORAGE_TOPIC", "_connect_status")
        .withEnv("CONFIG_STORAGE_REPLICATION_FACTOR", "1")
        .withEnv("OFFSET_STORAGE_REPLICATION_FACTOR", "1")
        .withEnv("STATUS_STORAGE_REPLICATION_FACTOR", "1")
        .withEnv("KEY_CONVERTER", "org.apache.kafka.connect.storage.StringConverter")
        .withEnv("VALUE_CONVERTER", "org.apache.kafka.connect.converters.ByteArrayConverter")
        .withExposedPorts(8083)
        .dependsOn(kafka)
        .waitingFor(
            Wait.forHttp("/connectors").forPort(8083).withStartupTimeout(Duration.ofMinutes(3)));
  }

  public static PostgreSQLContainer<?> postgres(String alias, String database) {
    return new PostgreSQLContainer<>("postgres:16.4-alpine")
        .withNetwork(NETWORK)
        .withNetworkAliases(alias)
        .withDatabaseName(database)
        .withUsername("shopflow")
        .withPassword("shopflow")
        .withCommand("postgres", "-c", "wal_level=logical");
  }

  public static MongoDBContainer mongo() {
    return new MongoDBContainer("mongo:7.0.14").withNetwork(NETWORK);
  }

  public static ElasticsearchContainer elasticsearch() {
    return new ElasticsearchContainer("docker.elastic.co/elasticsearch/elasticsearch:8.15.3")
        .withNetwork(NETWORK)
        .withEnv("xpack.security.enabled", "false")
        .withEnv("ES_JAVA_OPTS", "-Xms256m -Xmx256m");
  }

  public static GenericContainer<?> redis() {
    return new GenericContainer<>("redis:7.4-alpine")
        .withNetwork(NETWORK)
        .withNetworkAliases("redis")
        .withExposedPorts(6379);
  }

  /** SMTP em 1025, API HTTP em 8025. Imagem só amd64: roda emulada em Apple Silicon. */
  public static GenericContainer<?> mailhog() {
    return new GenericContainer<>("mailhog/mailhog:v1.0.1")
        .withNetwork(NETWORK)
        .withExposedPorts(1025, 8025)
        .waitingFor(Wait.forHttp("/api/v2/messages").forPort(8025));
  }

  public static ToxiproxyContainer toxiproxy() {
    return new ToxiproxyContainer("ghcr.io/shopify/toxiproxy:2.9.0").withNetwork(NETWORK);
  }

  /**
   * Proxy do Toxiproxy até uma porta da máquina de teste (ex.: um {@link HttpStub}). Exige {@code
   * org.testcontainers.Testcontainers.exposeHostPorts(hostPort)} antes de subir o toxiproxy. O
   * serviço testado aponta para {@code http://<toxiproxy host>:<mapped listenPort>}.
   */
  public static Proxy proxyToHost(
      ToxiproxyContainer toxiproxy, String name, int listenPort, int hostPort) throws IOException {
    var client = new ToxiproxyClient(toxiproxy.getHost(), toxiproxy.getControlPort());
    return client.createProxy(
        name, "0.0.0.0:" + listenPort, "host.testcontainers.internal:" + hostPort);
  }

  public static String httpUrl(GenericContainer<?> container, int port) {
    return "http://" + container.getHost() + ":" + container.getMappedPort(port);
  }

  /** Registra infra/debezium/{name}.json (o mesmo arquivo do compose) e espera RUNNING. */
  public static void registerConnector(GenericContainer<?> debezium, String name)
      throws IOException, InterruptedException {
    Path config =
        Path.of(System.getProperty("shopflow.repoRoot"), "infra", "debezium", name + ".json");
    String base = httpUrl(debezium, 8083) + "/connectors/" + name;
    var put =
        HTTP.send(
            HttpRequest.newBuilder(URI.create(base + "/config"))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofFile(config))
                .build(),
            HttpResponse.BodyHandlers.ofString());
    if (put.statusCode() >= 300) {
      throw new IllegalStateException("registro do conector falhou: " + put.body());
    }
    long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
    String status = "";
    while (System.nanoTime() < deadline) {
      status =
          HTTP.send(
                  HttpRequest.newBuilder(URI.create(base + "/status")).build(),
                  HttpResponse.BodyHandlers.ofString())
              .body();
      // conector + task RUNNING
      if (status.split("\"state\":\"RUNNING\"", -1).length - 1 >= 2) {
        return;
      }
      Thread.sleep(500);
    }
    throw new IllegalStateException("conector " + name + " não ficou RUNNING: " + status);
  }
}
