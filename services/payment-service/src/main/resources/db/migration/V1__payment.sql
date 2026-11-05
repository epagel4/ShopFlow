create table payment (
  id             uuid primary key,
  order_id       uuid        not null unique, -- um pagamento por pedido: chave de idempotência de negócio
  amount_cents   bigint      not null check (amount_cents > 0),
  status         varchar(20) not null,
  failure_reason varchar(200),
  created_at     timestamptz not null,
  updated_at     timestamptz not null,
  version        bigint      not null
);

-- Lida pelo Debezium (infra/debezium/payment-outbox.json).
-- shortcut: linhas nunca são apagadas; adicionar job de limpeza por created_at quando o volume importar.
create table outbox (
  id            uuid primary key,
  aggregatetype varchar(100) not null,
  aggregateid   varchar(100) not null,
  type          varchar(100) not null,
  payload       bytea        not null,
  created_at    timestamptz  not null default now()
);
