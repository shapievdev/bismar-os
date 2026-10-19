-- Базы ClickHouse.
--
-- raw    — сырой приём: Kafka engine, материализованные представления,
--          целевые таблицы Flink. TTL 90 дней (04_ttl.sql): вся история
--          живёт в Iceberg, ClickHouse держит горячее окно.
-- marts  — витрины, которые собирает dbt (target clickhouse).
-- pre_agg — pre-aggregations Cube (Cube создаёт объекты сам, базу — мы).

CREATE DATABASE IF NOT EXISTS raw;
CREATE DATABASE IF NOT EXISTS marts;
CREATE DATABASE IF NOT EXISTS pre_agg;
