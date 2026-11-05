create table orders (
  id              uuid primary key,
  customer_id     uuid        not null,
  idempotency_key varchar(100) unique, -- checkout repetido devolve o mesmo pedido
  total_cents     bigint      not null check (total_cents > 0),
  status          varchar(20) not null,
  payment_status  varchar(20) not null,
  cancel_reason   varchar(30),
  created_at      timestamptz not null,
  updated_at      timestamptz not null,
  version         bigint      not null
);

create index orders_customer on orders (customer_id, created_at desc);

create table order_item (
  order_id         uuid         not null references orders (id),
  product_id       uuid         not null,
  name             varchar(200) not null,
  quantity         int          not null check (quantity > 0),
  unit_price_cents bigint       not null check (unit_price_cents > 0),
  primary key (order_id, product_id)
);

-- Lida pelo Debezium (infra/debezium/order-outbox.json).
-- shortcut: linhas nunca são apagadas; adicionar job de limpeza por created_at quando o volume importar.
create table outbox (
  id            uuid primary key,
  aggregatetype varchar(100) not null,
  aggregateid   varchar(100) not null,
  type          varchar(100) not null,
  payload       bytea        not null,
  created_at    timestamptz  not null default now()
);

create table processed_message (
  event_id     uuid primary key,
  processed_at timestamptz not null default now()
);
