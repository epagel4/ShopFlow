#!/usr/bin/env bash
# Cria os tópicos de domínio (Published Language, ver docs/context-map.md) e seus DLTs. Idempotente.
set -euo pipefail
BOOTSTRAP=kafka:29092
TOPICS=(catalog.product inventory.stock order.order payment.payment)

for t in "${TOPICS[@]}"; do
  for name in "$t" "$t.DLT"; do
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
      --topic "$name" --partitions 3 --replication-factor 1
  done
done
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list
