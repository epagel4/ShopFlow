create table stock_item (
  product_id uuid primary key,
  seller_id  uuid   not null,
  on_hand    int    not null check (on_hand >= 0),
  -- segunda linha de defesa contra overselling, além do lock pessimista na reserva
  reserved   int    not null check (reserved >= 0 and reserved <= on_hand),
  version    bigint not null
);

create table reservation (
  order_id       uuid primary key,
  status         varchar(20) not null,
  created_at     timestamptz not null,
  expires_at     timestamptz not null,
  failure_reason varchar(30),
  version        bigint      not null
);

create index reservation_due on reservation (expires_at) where status = 'ACTIVE';

create table reservation_line (
  order_id   uuid not null references reservation (order_id),
  product_id uuid not null,
  quantity   int  not null check (quantity > 0),
  primary key (order_id, product_id)
);

-- Lida pelo Debezium (infra/debezium/inventory-outbox.json).
-- shortcut: linhas nunca são apagadas; adicionar job de limpeza por created_at quando o volume importar.
create table outbox (
  id            uuid primary key,
  aggregatetype varchar(100) not null,
  aggregateid   varchar(100) not null,
  type          varchar(100) not null,
  payload       bytea        not null,
  created_at    timestamptz  not null default now()
);

-- Deduplicação de consumidores (ProcessedMessages).
create table processed_message (
  event_id     uuid primary key,
  processed_at timestamptz not null default now()
);
