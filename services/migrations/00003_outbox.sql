-- +goose Up
-- Transactional outbox.
--
-- Таблица ЛОКАЛЬНАЯ: create_distributed_table для неё НЕ вызывается.
-- Запись в неё на координаторе и запись в шарды orders на воркерах идут
-- в одной распределённой транзакции Citus (2PC), поэтому инвариант outbox
-- сохраняется, а Debezium читает один слот репликации вместо N.
-- Обоснование и ограничения: docs/adr/0012-citus-cdc-outbox.md

CREATE TABLE orders_outbox (
    id             bigserial   PRIMARY KEY,
    event_id       uuid        NOT NULL UNIQUE,
    aggregate_type text        NOT NULL,
    aggregate_id   text        NOT NULL,
    event_type     text        NOT NULL,
    -- Сериализованное Protobuf-сообщение bismar.events.v1.*.
    -- Схема зарегистрирована в Schema Registry, Debezium передаёт байты как есть.
    payload        bytea       NOT NULL,
    producer       text        NOT NULL,
    -- trace_id из OpenTelemetry: событие связывается с трейсом запроса,
    -- который его породил.
    trace_id       text        NOT NULL DEFAULT '',
    created_at     timestamptz NOT NULL DEFAULT now()
);

-- Debezium Outbox Event Router требует REPLICA IDENTITY FULL, иначе в событии
-- не будет значений колонок при DELETE (очистка outbox не должна превращаться
-- в поток пустых tombstone-ов).
ALTER TABLE orders_outbox REPLICA IDENTITY FULL;

CREATE INDEX orders_outbox_created_idx ON orders_outbox (created_at);
CREATE INDEX orders_outbox_aggregate_idx ON orders_outbox (aggregate_type, aggregate_id);

-- Второй outbox — для событий склада. Разделение по таблицам даёт разные
-- топики без SMT-роутинга по содержимому.
CREATE TABLE stock_outbox (
    id             bigserial   PRIMARY KEY,
    event_id       uuid        NOT NULL UNIQUE,
    aggregate_type text        NOT NULL,
    aggregate_id   text        NOT NULL,
    event_type     text        NOT NULL,
    payload        bytea       NOT NULL,
    producer       text        NOT NULL,
    trace_id       text        NOT NULL DEFAULT '',
    created_at     timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE stock_outbox REPLICA IDENTITY FULL;
CREATE INDEX stock_outbox_created_idx ON stock_outbox (created_at);

-- +goose Down
DROP TABLE IF EXISTS stock_outbox;
DROP TABLE IF EXISTS orders_outbox;
