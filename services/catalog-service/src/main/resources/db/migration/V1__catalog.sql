create table seller (
  id    uuid primary key,
  name  varchar(200) not null,
  email varchar(200) not null unique
);

create table category (
  id   uuid primary key,
  name varchar(100) not null unique
);

create table product (
  id          uuid primary key,
  seller_id   uuid         not null references seller (id),
  sku         varchar(64)  not null,
  name        varchar(200) not null,
  description text,
  category_id uuid         not null references category (id),
  price_cents bigint       not null check (price_cents > 0),
  status      varchar(20)  not null,
  version     bigint       not null,
  unique (seller_id, sku)
);

-- Lida pelo Debezium (infra/debezium/catalog-outbox.json).
-- shortcut: linhas nunca são apagadas; adicionar job de limpeza por created_at quando o volume importar.
create table outbox (
  id            uuid primary key,
  aggregatetype varchar(100) not null,
  aggregateid   varchar(100) not null,
  type          varchar(100) not null,
  payload       bytea        not null,
  created_at    timestamptz  not null default now()
);
