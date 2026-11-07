package com.shopflow.kafka;

import io.micrometer.observation.ObservationPredicate;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.http.server.observation.ServerRequestObservationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * Outbox e deduplicação para quem tem JDBC; retry + DLT + endpoint admin para quem consome (tem
 * group-id).
 */
@AutoConfiguration(
    afterName = {
      "org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration",
      "org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration"
    })
public class ShopFlowKafkaAutoConfiguration {

  /**
   * Healthcheck do Docker e scrape do Prometheus batem em /actuator a cada poucos segundos; sem
   * isso eles viram milhares de traces de um span e expulsam os traces da saga do Jaeger.
   */
  @Configuration(proxyBeanMethods = false)
  @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
  static class ActuatorObservationConfiguration {
    @Bean
    ObservationPredicate skipActuatorObservations() {
      return (name, context) ->
          !(context instanceof ServerRequestObservationContext request
              && request.getCarrier().getRequestURI().startsWith("/actuator"));
    }
  }

  @Configuration(proxyBeanMethods = false)
  @ConditionalOnClass(name = "org.springframework.jdbc.core.JdbcTemplate")
  @ConditionalOnBean(type = "org.springframework.jdbc.core.JdbcTemplate")
  static class OutboxConfiguration {
    @Bean
    OutboxWriter outboxWriter(
        JdbcTemplate jdbc,
        KafkaProperties kafka,
        ObjectProvider<Tracer> tracer,
        ObjectProvider<Propagator> propagator) {
      return new OutboxWriter(
          jdbc,
          kafka.getProperties(),
          tracer.getIfAvailable(() -> Tracer.NOOP),
          propagator.getIfAvailable(() -> Propagator.NOOP));
    }

    @Bean
    ProcessedMessages processedMessages(JdbcTemplate jdbc) {
      return new ProcessedMessages(jdbc);
    }
  }

  @Configuration(proxyBeanMethods = false)
  @ConditionalOnProperty("spring.kafka.consumer.group-id")
  static class DeadLetterConfiguration {

    @Bean
    DeadLetterPublisher deadLetterPublisher(KafkaProperties kafka) {
      return new DeadLetterPublisher(kafka);
    }

    @Bean
    CommonErrorHandler kafkaErrorHandler(
        DeadLetterPublisher publisher,
        @Value("${shopflow.kafka.retry.attempts:3}") int attempts,
        @Value("${shopflow.kafka.retry.initial-interval-ms:500}") long initialIntervalMs) {
      var backOff = new ExponentialBackOffWithMaxRetries(attempts);
      backOff.setInitialInterval(initialIntervalMs);
      backOff.setMultiplier(2.0);
      backOff.setMaxInterval(10_000);
      // erros não-retentáveis (desserialização, conversão) vão direto ao DLT
      var handler = new DefaultErrorHandler(publisher.recoverer(), backOff);
      // banco/Mongo fora do ar não é defeito da mensagem: segura a partição e tenta até voltar, em
      // vez de esvaziar o tópico para o DLT durante a queda
      var untilBack = new ExponentialBackOff(initialIntervalMs, 2.0);
      untilBack.setMaxInterval(10_000);
      handler.setBackOffFunction(
          (record, ex) -> isInfrastructureFailure(ex) ? untilBack : null); // null = backOff padrão
      return handler;
    }

    static boolean isInfrastructureFailure(Throwable ex) {
      for (Throwable t = ex; t != null; t = t.getCause()) {
        if (t instanceof DataAccessResourceFailureException
            || t instanceof TransientDataAccessException
            || t instanceof CannotCreateTransactionException) {
          return true;
        }
      }
      return false;
    }

    @Bean
    @ConditionalOnWebApplication
    DeadLetterController deadLetterController(
        DeadLetterPublisher publisher, KafkaProperties kafka) {
      return new DeadLetterController(publisher, kafka);
    }
  }
}
