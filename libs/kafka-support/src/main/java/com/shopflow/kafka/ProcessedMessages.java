package com.shopflow.kafka;

import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Deduplicação de consumidores: registra o eventId na mesma transação do efeito. Se a transação
 * falhar, o registro some junto e a reentrega é processada; se commitar, a reentrega vira no-op.
 *
 * <p>Tabela esperada: {@code processed_message(event_id uuid pk, processed_at timestamptz)}.
 */
public class ProcessedMessages {

  private final JdbcTemplate jdbc;

  public ProcessedMessages(JdbcTemplate jdbc) {
    this.jdbc = jdbc;
  }

  /**
   * @return true na primeira vez que o evento é visto; false se já foi processado.
   */
  public boolean firstTime(String eventId) {
    if (!TransactionSynchronizationManager.isActualTransactionActive()) {
      throw new IllegalStateException("deduplicação exige a mesma transação do efeito");
    }
    return jdbc.update(
            "insert into processed_message (event_id) values (?) on conflict do nothing",
            UUID.fromString(eventId))
        == 1;
  }
}
