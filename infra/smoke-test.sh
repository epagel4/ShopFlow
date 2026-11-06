#!/usr/bin/env bash
# Sobe a infra e verifica que cada componente responde e está configurado como os serviços vão esperar.
# Uso: infra/smoke-test.sh  (na raiz do repo)
set -uo pipefail
cd "$(dirname "$0")/.."

fail=0
check() { # check "<descrição>" <comando...>
  local desc=$1; shift
  if out=$("$@" 2>&1); then echo "  ok    $desc"; else echo "  FALHA $desc"; echo "$out" | sed 's/^/        /' | tail -5; fail=1; fi
}
dc() { docker compose "$@"; }

echo "Subindo infra (pode levar alguns minutos na primeira vez)..."
# --wait trata a saída de um one-shot (*-init) como falha: espera só os de longa duração e roda os init à parte
long_running=$(dc config --services | grep -v -- '-init$')
# shellcheck disable=SC2086
dc up -d --build --wait --wait-timeout 300 $long_running || { echo "compose up falhou"; dc ps; exit 1; }
dc up -d kafka-init debezium-init
# --wait não aguarda serviços one-shot: espera kafka-init terminar
for _ in $(seq 1 30); do [ "$(dc ps -a kafka-init --format '{{.State}}')" = exited ] && break; sleep 2; done

echo "Kafka"
expected="catalog.product catalog.product.DLT inventory.stock inventory.stock.DLT order.order order.order.DLT payment.payment payment.payment.DLT"
check "kafka-init terminou com sucesso" test "$(dc ps -a kafka-init --format '{{.ExitCode}}')" = 0
topics=$(dc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list)
for t in $expected; do check "tópico $t existe" grep -qx "$t" <<<"$topics"; done
check "auto-create de tópicos desligado" bash -c \
  "docker compose exec -T kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:29092 --entity-type brokers --entity-name 1 --describe --all | grep -q 'auto.create.topics.enable=false'"

echo "Schema Registry"
check "compatibilidade global = BACKWARD" bash -c "curl -fs localhost:18081/config | grep -q '\"BACKWARD\"'"
schema='{"schema":"{\"type\":\"record\",\"name\":\"Smoke\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"}]}"}'
check "registra schema Avro" curl -fs -X POST -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  --data "$schema" localhost:18081/subjects/smoke-test-value/versions
# campo novo sem default quebra BACKWARD: o registry tem que recusar
breaking='{"schema":"{\"type\":\"record\",\"name\":\"Smoke\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"x\",\"type\":\"int\"}]}"}'
check "recusa evolução incompatível" bash -c "curl -s -o /dev/null -w '%{http_code}' -X POST -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  --data '$breaking' localhost:18081/subjects/smoke-test-value/versions | grep -q 409"
curl -fs -X DELETE localhost:18081/subjects/smoke-test-value >/dev/null
curl -fs -X DELETE 'localhost:18081/subjects/smoke-test-value?permanent=true' >/dev/null

echo "Debezium"
check "plugin PostgresConnector disponível" bash -c "curl -fs localhost:8083/connector-plugins | grep -q io.debezium.connector.postgresql.PostgresConnector"

echo "Postgres"
for svc in catalog:catalog inventory:inventory order:orders payment:payment; do
  name=${svc%%:*}; db=${svc##*:}
  check "postgres-$name wal_level=logical" bash -c \
    "docker compose exec -T postgres-$name psql -U shopflow -d $db -tAc 'show wal_level' | grep -qx logical"
done
check "postgres-notification responde" dc exec -T postgres-notification pg_isready -U shopflow -d notification

echo "Stores"
check "mongo ping" dc exec -T mongo mongosh --quiet --eval "db.adminCommand('ping').ok"
check "redis PONG" bash -c "docker compose exec -T redis redis-cli ping | grep -q PONG"
check "elasticsearch green/yellow" bash -c "curl -fs localhost:9200/_cluster/health | grep -Eq '\"status\":\"(green|yellow)\"'"

echo "E-mail e observabilidade"
check "mailhog API" curl -fs localhost:8025/api/v2/messages
check "jaeger UI" curl -fs -o /dev/null localhost:26686
check "jaeger aceita OTLP HTTP" bash -c "curl -s -o /dev/null -w '%{http_code}' -X POST -H 'Content-Type: application/json' -d '{}' localhost:24318/v1/traces | grep -q 200"
check "prometheus ready" curl -fs localhost:19090/-/ready
check "grafana health" curl -fs localhost:13000/api/health
check "grafana com datasources Prometheus e Jaeger" bash -c \
  "curl -fs -u admin:admin localhost:13000/api/datasources | grep -q '\"uid\":\"prometheus\"' && curl -fs -u admin:admin localhost:13000/api/datasources | grep -q '\"uid\":\"jaeger\"'"
check "grafana com o dashboard de lag e CDC" bash -c "curl -fs localhost:13000/api/dashboards/uid/shopflow-kafka > /dev/null"
check "prometheus: todos os alvos (serviços, kafka, slots) up" bash -c \
  "curl -fs localhost:19090/api/v1/targets | python3 -c 'import json,sys; t=json.load(sys.stdin)[\"data\"][\"activeTargets\"]; sys.exit(0 if len(t) >= 14 and all(x[\"health\"] == \"up\" for x in t) else 1)'"
check "regras de alerta carregadas" bash -c "curl -fs localhost:19090/api/v1/rules | grep -q ConsumerLagAlto"

echo "Fluxo catalog → outbox → Debezium → Kafka → search"
for _ in $(seq 1 30); do [ "$(dc ps -a debezium-init --format '{{.State}}')" = exited ] && break; sleep 2; done
check "conector catalog-outbox RUNNING" bash -c \
  "curl -fs localhost:8083/connectors/catalog-outbox/status | grep -o '\"state\":\"RUNNING\"' | wc -l | grep -q 2"
json() { python3 -c "import json,sys; print(json.load(sys.stdin)$1)"; }
seller=$(curl -fs -X POST -H 'Content-Type: application/json' localhost:8101/sellers \
  -d "{\"name\":\"Smoke\",\"email\":\"smoke-$RANDOM$RANDOM@shopflow.dev\"}" | json "['id']")
category=$(curl -fs -X POST -H 'Content-Type: application/json' localhost:8101/categories \
  -d "{\"name\":\"Smoke $RANDOM$RANDOM\"}" | json "['id']")
product=$(curl -fs -X POST -H 'Content-Type: application/json' -H "X-Seller-Id: $seller" localhost:8101/products \
  -d "{\"sku\":\"SMOKE-$RANDOM\",\"name\":\"Chaleira elétrica smoke\",\"categoryId\":\"$category\",\"priceCents\":12990}" | json "['id']")
check "produto criado no catalog" test -n "$product"
found=""
for _ in $(seq 1 30); do
  curl -fs "localhost:8107/search?q=chaleira&categoryId=$category" | grep -q "$product" && { found=1; break; }
  sleep 1
done
check "produto aparece no search-service" test -n "$found"

echo "Fluxo catalog → inventory e catalog → cart"
check "conector inventory-outbox RUNNING" bash -c \
  "curl -fs localhost:8083/connectors/inventory-outbox/status | grep -o '\"state\":\"RUNNING\"' | wc -l | grep -q 2"
stock=""
for _ in $(seq 1 30); do curl -fs "localhost:8102/stock/$product" >/dev/null && { stock=1; break; }; sleep 1; done
check "inventory criou item de estoque a partir do ProductCreated" test -n "$stock"
check "reposição de estoque pelo dono" bash -c "curl -fs -X POST -H 'Content-Type: application/json' -H 'X-Seller-Id: $seller' \
  localhost:8102/stock/$product/replenish -d '{\"quantity\":10}' | grep -q '\"available\":10'"
check "disponibilidade consultável" bash -c "curl -fs 'localhost:8102/availability?productIds=$product' | grep -q '\"available\":10'"
customer=$(python3 -c 'import uuid; print(uuid.uuid4())')
check "item no carrinho com preço do catálogo" bash -c "curl -fs -X PUT -H 'Content-Type: application/json' -H 'X-Customer-Id: $customer' \
  localhost:8103/cart/items/$product -d '{\"quantity\":2}' | grep -q '\"totalCents\":25980'"
curl -fs -X PATCH -H 'Content-Type: application/json' -H "X-Seller-Id: $seller" "localhost:8101/products/$product/price" \
  -d '{"priceCents":9990}' >/dev/null
repriced=""
for _ in $(seq 1 30); do
  curl -fs -H "X-Customer-Id: $customer" localhost:8103/cart | grep -q '"totalCents":19980' && { repriced=1; break; }
  sleep 1
done
check "carrinho recalculado após PriceChanged" test -n "$repriced"

echo "Saga do pedido"
for c in order-outbox payment-outbox; do
  check "conector $c RUNNING" bash -c \
    "curl -fs localhost:8083/connectors/$c/status | grep -o '\"state\":\"RUNNING\"' | wc -l | grep -q 2"
done
# espera o status do pedido (admin) chegar a um valor; imprime o último visto
await_order() {
  local order=$1 want=$2 got=""
  for _ in $(seq 1 45); do
    got=$(curl -fs "localhost:8104/admin/orders/$order" | json "['status']" 2>/dev/null)
    [ "$got" = "$want" ] && return 0
    sleep 1
  done
  echo "        pedido $order: esperado $want, visto $got"; return 1
}
checkout() { # $1 customer → orderId
  curl -fs -X POST -H "X-Customer-Id: $1" -H "Idempotency-Key: smoke-$1" localhost:8103/cart/checkout | json "['id']"
}
# caminho feliz: 2 unidades do produto (9990) com estoque 10
happy=$(checkout "$customer")
check "checkout cria pedido" test -n "$happy"
check "saga feliz chega a PAID" await_order "$happy" PAID
committed=""
for _ in $(seq 1 30); do # baixa é assíncrona: OrderPaid → inventory
  curl -fs "localhost:8102/stock/$product" | grep -q '"onHand":8,"reserved":0' && { committed=1; break; }
  sleep 1
done
check "estoque baixado (10 → 8)" test -n "$committed"
check "pagamento COMPLETED" bash -c "curl -fs localhost:8105/payments/$happy | grep -q COMPLETED"
check "carrinho esvaziado após OrderCreated" bash -c "curl -fs -H 'X-Customer-Id: $customer' localhost:8103/cart | grep -q '\"items\":\[\]'"
curl -fs -X POST "localhost:8104/admin/orders/$happy/ship" >/dev/null
check "envio e entrega" bash -c "curl -fs -X POST localhost:8104/admin/orders/$happy/deliver | grep -q DELIVERED"

# pagamento recusado: preço com centavos 13 → compensação libera o estoque
declined_product=$(curl -fs -X POST -H 'Content-Type: application/json' -H "X-Seller-Id: $seller" localhost:8101/products \
  -d "{\"sku\":\"SMOKE-D-$RANDOM\",\"name\":\"Produto recusado\",\"categoryId\":\"$category\",\"priceCents\":5013}" | json "['id']")
for _ in $(seq 1 30); do curl -fs "localhost:8102/stock/$declined_product" >/dev/null && break; sleep 1; done
curl -fs -X POST -H 'Content-Type: application/json' -H "X-Seller-Id: $seller" \
  "localhost:8102/stock/$declined_product/replenish" -d '{"quantity":3}' >/dev/null
buyer=$(python3 -c 'import uuid; print(uuid.uuid4())')
curl -fs -X PUT -H 'Content-Type: application/json' -H "X-Customer-Id: $buyer" \
  "localhost:8103/cart/items/$declined_product" -d '{"quantity":1}' >/dev/null
declined=$(checkout "$buyer")
check "pagamento recusado cancela o pedido" await_order "$declined" CANCELLED
check "motivo PAYMENT_FAILED" bash -c "curl -fs localhost:8104/admin/orders/$declined | grep -q PAYMENT_FAILED"
released=""
for _ in $(seq 1 30); do
  curl -fs "localhost:8102/stock/$declined_product" | grep -q '"onHand":3,"reserved":0' && { released=1; break; }
  sleep 1
done
check "compensação liberou o estoque" test -n "$released"

# pré-checagem: sem estoque, o checkout é recusado de forma síncrona
broke=$(python3 -c 'import uuid; print(uuid.uuid4())')
curl -fs -X PUT -H 'Content-Type: application/json' -H "X-Customer-Id: $broke" \
  "localhost:8103/cart/items/$declined_product" -d '{"quantity":4}' >/dev/null
echo "Gateway e notificação"
check "gateway roteia busca" bash -c "curl -fs 'localhost:8100/api/search?q=chaleira' | grep -q '\"items\"'"
check "gateway agrega pedido + pagamento" bash -c \
  "curl -fs -H 'X-Customer-Id: $customer' localhost:8100/api/orders/$happy/summary | grep -q '\"status\":\"COMPLETED\"'"
check "gateway não expõe POST /orders" bash -c \
  "test \$(curl -s -o /dev/null -w '%{http_code}' -X POST localhost:8100/api/orders) = 404"
check "gateway recusa travessia de caminho" bash -c \
  "test \$(curl -s -o /dev/null -w '%{http_code}' --path-as-is 'localhost:8100/api/stock/../availability?productIds=x') = 400"
check "e-mails do pedido feliz no MailHog" bash -c \
  "curl -fs 'localhost:8025/api/v2/search?kind=to&query=$customer@clientes.shopflow.dev' | python3 -c 'import json,sys; sys.exit(0 if json.load(sys.stdin)[\"total\"] >= 3 else 1)'"

check "checkout sem estoque → 409" bash -c \
  "test \$(curl -s -o /dev/null -w '%{http_code}' -X POST -H 'X-Customer-Id: $broke' localhost:8103/cart/checkout) = 409"

echo
if [ $fail = 0 ]; then echo "SMOKE TEST OK"; else echo "SMOKE TEST FALHOU"; fi
exit $fail
