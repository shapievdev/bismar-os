# DDL ClickHouse

Файлы применяются по порядку контейнером `clickhouse-init`
(`deploy/compose/scripts/clickhouse-init.sh`). Все операторы идемпотентны
(`IF NOT EXISTS`), поэтому повторный запуск безопасен.

| Файл | Что делает |
|---|---|
| `01_databases.sql` | базы `raw`, `marts`, `pre_agg` |
| `02_kafka_engine.sql` | Kafka engine на топики `cdc.*` + materialized views → `raw.*` |
| `03_flink_targets.sql` | целевые таблицы Flink-джоб (создаются всегда, на профиле `core` пустые) |
| `04_ttl.sql` | TTL: сырой слой 90 дней, минутные агрегаты 14 дней |

Плейсхолдеры `{kafka_bootstrap}` и `{schema_registry_url}` подставляет
скрипт инициализации из переменных окружения.

## Два режима приёма

Переключаются переменной `CLICKHOUSE_INGEST_MODE`:

| Режим | Что читает ClickHouse | Когда |
|---|---|---|
| `kafka_engine` | топики `cdc.*` (Avro + Schema Registry) напрямую | этап 1, без Flink |
| `flink` | ничего; все таблицы наполняет Flink | этап 2, профиль `stream` |

В режиме `flink` скрипт инициализации **отсоединяет** materialized views
(`DETACH`), а не удаляет их: переключиться обратно можно одним `ATTACH`,
не теряя накопленные данные.

**Важно:** если профиль `stream` поднят, а режим остался `kafka_engine`,
данные пишут оба пути, и в `raw.orders` появятся дубли с разными версиями.
ReplacingMergeTree схлопнет их по ключу, но счётчики до мержа будут завышены.
README, раздел troubleshooting, описывает, как переключиться корректно.

## Проверка

```bash
docker compose exec clickhouse clickhouse-client --user "$CLICKHOUSE_USER" \
  --password "$CLICKHOUSE_PASSWORD" -q "
    SELECT database, name, engine FROM system.tables
    WHERE database IN ('raw','marts') ORDER BY database, name FORMAT PrettyCompact"

-- состояние потребителей Kafka engine
docker compose exec clickhouse clickhouse-client -q "
  SELECT table, last_exception, num_messages_read
  FROM system.kafka_consumers FORMAT Vertical"

-- ошибки разбора, если витрина расходится с источником
docker compose exec clickhouse clickhouse-client -q "
  SELECT topic, count(), max(occurred_at) FROM raw.cdc_errors GROUP BY topic"
```
