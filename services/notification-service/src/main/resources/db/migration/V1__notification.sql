-- Deduplicação de consumidores (ProcessedMessages).
create table processed_message (
  event_id     uuid primary key,
  processed_at timestamptz not null default now()
);

-- Read model mínimo: só OrderCreated traz o cliente; os demais eventos de pedido não.
create table order_customer (
  order_id    uuid primary key,
  customer_id uuid not null
);
