#!/usr/bin/env bash
# Demo do ShopFlow, tudo pela API pública (gateway :8100):
#   1. vendedor cadastra dois produtos e repõe estoque; o catálogo chega à busca por evento;
#   2. pedido feliz: carrinho → checkout → estoque reservado → pagamento → PAID → estoque baixado;
#   3. pagamento recusado (preço terminado em 13 centavos): saga compensa → CANCELLED e estoque liberado.
# Para cada pedido mostra o resumo, o histórico (CQRS), os e-mails e o link do trace no Jaeger.
#
# Uso: ./demo.sh   (sobe o docker compose se o gateway não estiver respondendo)
set -Eeuo pipefail
cd "$(dirname "$0")"

GW=http://localhost:8100
CONNECT=http://localhost:8083
MAILHOG=http://localhost:8025
JAEGER=http://localhost:26686
GRAFANA=http://localhost:13000

bold=$'\033[1m' blue=$'\033[1;34m' green=$'\033[32m' red=$'\033[31m' dim=$'\033[2m' reset=$'\033[0m'
step() { printf '\n%s▶ %s%s\n' "$blue" "$*" "$reset"; }
ok() { printf '  %s✓%s %s\n' "$green" "$reset" "$*"; }
info() { printf '  %s%s%s\n' "$dim" "$*" "$reset"; }
trap 'printf "\n%s✗ demo falhou na linha %s%s\n" "$red" "$LINENO" "$reset"' ERR

# api MÉTODO CAMINHO [JSON] [HEADER...]: corpo da resposta; falha em status >= 400
api() {
  local method=$1 path=$2 body=${3:-}
  shift 3 || shift $#
  local args=(-fsS -X "$method" -H 'Content-Type: application/json')
  for h in "$@"; do args+=(-H "$h"); done
  [[ -n $body ]] && args+=(-d "$body")
  curl "${args[@]}" "$GW$path"
}

# wait_for DESCRIÇÃO SEGUNDOS COMANDO...: repete o comando até ele dar certo
wait_for() {
  local what=$1 timeout=$2 start=$SECONDS
  shift 2
  until "$@" > /dev/null 2>&1; do
    if ((SECONDS - start > timeout)); then
      printf '  %s✗ timeout (%ss) esperando: %s%s\n' "$red" "$timeout" "$what" "$reset"
      return 1
    fi
    sleep 1
  done
}

uuid() { python3 -c 'import uuid; print(uuid.uuid4())'; }
hex() { python3 -c "import secrets; print(secrets.token_hex($1))"; }
brl() { python3 -c "c=$1; print(f'R\$ {c // 100},{c % 100:02d}')"; }
connectors_running() {
  for c in catalog inventory order payment; do
    curl -fs "$CONNECT/connectors/$c-outbox/status" | jq -e '.connector.state == "RUNNING"'
  done
}

# ---------- ambiente ----------
step "Ambiente"
if ! curl -fs "$GW/actuator/health" > /dev/null 2>&1; then
  info "gateway fora do ar: docker compose up -d (a primeira build leva alguns minutos)"
  docker compose up -d --build > /dev/null
fi
wait_for "gateway saudável" 600 curl -fs "$GW/actuator/health"
wait_for "conectores Debezium RUNNING" 180 connectors_running
ok "gateway e conectores de outbox de pé"

# ---------- catálogo ----------
step "Vendedor cadastra produtos"
tag=$(hex 3)
seller=$(api POST /api/catalog/sellers "{\"name\":\"Loja Demo $tag\",\"email\":\"demo-$tag@shopflow.dev\"}" | jq -r .id)
S="X-Seller-Id: $seller"
category=$(api POST /api/catalog/categories "{\"name\":\"Demo $tag\"}" | jq -r .id)
mug=$(api POST /api/catalog/products "{\"sku\":\"MUG-$tag\",\"name\":\"Caneca ShopFlow $tag\",\"categoryId\":\"$category\",\"priceCents\":4990}" "$S" | jq -r .id)
shirt=$(api POST /api/catalog/products "{\"sku\":\"TEE-$tag\",\"name\":\"Camiseta ShopFlow $tag\",\"categoryId\":\"$category\",\"priceCents\":7913}" "$S" | jq -r .id)
ok "Caneca $(brl 4990) e Camiseta $(brl 7913) ${dim}(centavos 13: o gateway de pagamento simulado sempre recusa)${reset}"

for p in "$mug" "$shirt"; do
  wait_for "inventory criar o estoque (evento ProductCreated)" 60 api GET "/api/stock/$p"
  api POST "/api/stock/$p/replenish" '{"quantity":10}' "$S" > /dev/null
done
ok "estoque: 10 unidades de cada (o inventory criou o item ao receber ProductCreated)"

wait_for "produto na busca (Elasticsearch)" 60 \
  bash -c "curl -fs '$GW/api/search?q=Caneca%20ShopFlow%20$tag' | jq -e '.total >= 1'"
ok "busca: $(api GET "/api/search?q=Caneca%20ShopFlow%20$tag" | jq -r '.items[0] | "\(.name) — \(.categoryName)"')"

# checkout CLIENTE PRODUTO QTD: imprime "orderId traceId"
checkout() {
  local customer=$1 product=$2 qty=$3 trace
  trace=$(hex 16)
  api PUT "/api/cart/items/$product" "{\"quantity\":$qty}" "X-Customer-Id: $customer" > /dev/null
  info "carrinho: $(api GET /api/cart '' "X-Customer-Id: $customer" | jq -r '"\(.items | length) item(ns), total \(.totalCents) centavos"')" >&2
  local id
  id=$(api POST /api/cart/checkout '' "X-Customer-Id: $customer" "Idempotency-Key: demo-$trace" \
    "traceparent: 00-$trace-$(hex 8)-01" | jq -r .id)
  echo "$id $trace"
}

order_is() { # order_is CLIENTE PEDIDO STATUS
  api GET "/api/orders/$2" '' "X-Customer-Id: $1" | jq -e --arg s "$3" '.status == $s'
}

history_is() { # history_is CLIENTE PEDIDO STATUS PAGAMENTO
  api GET /api/orders '' "X-Customer-Id: $1" |
    jq -e --arg o "$2" --arg s "$3" --arg p "$4" 'any(.[]; .orderId == $o and .status == $s and .paymentStatus == $p)'
}

stock_is() { # stock_is PRODUTO ON_HAND RESERVED
  api GET "/api/stock/$1" | jq -e --argjson h "$2" --argjson r "$3" '.onHand == $h and .reserved == $r'
}

emails() { # emails CLIENTE: assuntos recebidos, mais antigos primeiro
  curl -fs "$MAILHOG/api/v2/search?kind=to&query=$1@clientes.shopflow.dev" |
    jq -r '.items | reverse | .[].Content.Headers.Subject[0]' |
    python3 -c 'import sys, email.header as h; [print("    ✉", str(h.make_header(h.decode_header(l.strip())))) for l in sys.stdin]'
}

show() { # show CLIENTE PEDIDO TRACE
  info "resumo (gateway agrega pedido + pagamento):"
  api GET "/api/orders/$2/summary" '' "X-Customer-Id: $1" |
    jq -r '"    pedido \(.order.status) · pagamento \(.payment.status // "—") · total \(.order.totalCents) centavos\(if .order.cancelReason then " · motivo \(.order.cancelReason)" else "" end)"'
  info "histórico do cliente (read model Mongo, GET /api/orders):"
  api GET /api/orders '' "X-Customer-Id: $1" |
    jq -r --arg o "$2" '.[] | select(.orderId == $o) | "    " + ([.timeline[].type] | join(" → "))'
  info "e-mails (MailHog):"
  emails "$1"
  info "trace: $JAEGER/trace/$3"
}

# ---------- pedido feliz ----------
step "Pedido feliz: 2 canecas"
alice=$(uuid)
read -r happy happy_trace < <(checkout "$alice" "$mug" 2)
info "pedido $happy criado (CREATED); a saga segue por eventos"
wait_for "pedido PAID" 60 order_is "$alice" "$happy" PAID
ok "PAID: estoque reservado → pagamento capturado"
wait_for "baixa do estoque" 30 stock_is "$mug" 8 0
ok "estoque da caneca: onHand 10 → 8, reserved 0 (StockCommitted)"
wait_for "histórico e e-mails" 30 history_is "$alice" "$happy" PAID COMPLETED
show "$alice" "$happy" "$happy_trace"

# ---------- pagamento recusado ----------
step "Pagamento recusado: 1 camiseta (compensação)"
bob=$(uuid)
read -r declined declined_trace < <(checkout "$bob" "$shirt" 1)
info "pedido $declined criado"
wait_for "pedido CANCELLED" 60 order_is "$bob" "$declined" CANCELLED
ok "CANCELLED por PAYMENT_FAILED: a saga desfez a reserva"
wait_for "estoque liberado" 30 stock_is "$shirt" 10 0
ok "estoque da camiseta: reserved volta a 0, onHand continua 10 (StockReservationReleased)"
wait_for "histórico" 30 history_is "$bob" "$declined" CANCELLED FAILED
show "$bob" "$declined" "$declined_trace"

step "Pronto"
ok "dashboard de lag e CDC: $GRAFANA/d/shopflow-kafka"
ok "outros cenários: python3 infra/chaos_test.py (falhas), infra/smoke-test.sh, ./ci.sh"
