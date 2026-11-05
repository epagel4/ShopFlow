#!/bin/sh
# Registra (ou atualiza) cada infra/debezium/<nome>.json como conector <nome>. Idempotente (PUT).
set -eu
for f in /connectors/*.json; do
  name=$(basename "$f" .json)
  echo "registrando $name"
  curl -fsS -X PUT -H 'Content-Type: application/json' --data @"$f" "http://debezium:8083/connectors/$name/config"
  echo
done
