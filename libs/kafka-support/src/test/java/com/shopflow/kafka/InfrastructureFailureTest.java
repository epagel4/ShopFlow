package com.shopflow.kafka;

import static com.shopflow.kafka.ShopFlowKafkaAutoConfiguration.DeadLetterConfiguration.isInfrastructureFailure;
import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.transaction.CannotCreateTransactionException;

class InfrastructureFailureTest {

  @Test
  void storeOutagesRetryUntilBack() {
    assertThat(isInfrastructureFailure(wrapped(new DataAccessResourceFailureException("mongo"))))
        .isTrue();
    assertThat(isInfrastructureFailure(wrapped(new CannotCreateTransactionException("pg"))))
        .isTrue();
    assertThat(isInfrastructureFailure(wrapped(new QueryTimeoutException("lento")))).isTrue();
  }

  @Test
  void messageDefectsKeepTheRetryBudgetAndGoToDlt() {
    assertThat(isInfrastructureFailure(wrapped(new IllegalStateException("pedido desconhecido"))))
        .isFalse();
    assertThat(isInfrastructureFailure(wrapped(new DataIntegrityViolationException("check"))))
        .isFalse();
  }

  private static Exception wrapped(Exception cause) {
    return new ListenerExecutionFailedException("listener falhou", cause);
  }
}
