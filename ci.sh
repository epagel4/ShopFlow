#!/usr/bin/env bash
# Pipeline de CI do ShopFlow. O mesmo script roda local e no GitHub Actions (.github/workflows/ci.yml).
# Precisa de Docker (Testcontainers). Com 8 GB para o Docker, rode com o Compose parado.
set -Eeuo pipefail # -E: o trap ERR vale dentro das funções
cd "$(dirname "$0")"

current=""
trap 'echo; echo "✗ CI FALHOU no estágio: $current"' ERR
stage() { current="$1"; echo; echo "══ $1"; }
gradle() { ./gradlew --console=plain "$@"; }

stage "1/4 compilação e formatação"
gradle spotlessCheck compileTestJava

stage "2/4 contratos — consumidor (order-service) gera os pacts"
rm -rf build/pacts
gradle :services:order-service:contractTest

stage "3/4 contratos — provedores (inventory, payment) verificam os pacts"
gradle :services:inventory-service:contractTest :services:payment-service:contractTest

stage "4/4 testes unitários e de integração"
gradle test

echo; echo "✓ CI OK"
