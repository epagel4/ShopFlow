-- Trace W3C de quem gravou o evento; o Debezium o publica no header traceparent (Fase 9).
alter table outbox add column traceparent varchar(55);
