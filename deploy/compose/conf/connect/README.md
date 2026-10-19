# Коннекторы Kafka Connect

Два коннектора Debezium с **разными конвертерами** — это осознанное решение,
а не недосмотр (см. [ADR-0011](../../../../docs/adr/0011-protobuf-events-avro-cdc.md)).

## `bismar-outbox` — бизнес-события

Читает `orders_outbox` и `stock_outbox`, прогоняет через Outbox Event Router
и публикует в `bismar.orders.events` / `bismar.stock.events`.

Ключевая деталь: `value.converter` — это **ByteArrayConverter**, а не Avro.
Причина в том, что в колонке `payload` уже лежит готовое Protobuf-сообщение
в формате Confluent (magic-байт `0x00`, 4 байта schema ID, индексы сообщения,
затем тело). Его собирает сервис через `services/pkg/schemaregistry`.
ByteArrayConverter отдаёт эти байты в Kafka без изменений, поэтому потребители
(Flink, ClickHouse) читают их штатным `KafkaProtobufDeserializer`
со схемой из Schema Registry.

Если бы здесь стоял AvroConverter, он завернул бы Protobuf-байты в Avro-поле
типа `bytes` — и схема в реестре описывала бы не событие, а обёртку.

| Параметр | Значение | Почему |
|---|---|---|
| `binary.handling.mode` | `bytes` | иначе `bytea` приедет как base64-строка и ByteArrayConverter отдаст текст |
| `publication.autocreate.mode` | `disabled` | публикацию создаёт миграция `00004_cdc_publication.sql`, состав таблиц под CDC лежит в git |
| `snapshot.mode` | `no_data` | снимок outbox не нужен: это журнал, историю публиковать заново нельзя |
| `tombstones.on.delete` | `false` | очистка outbox (ассет Dagster) не должна порождать поток tombstone-ов |
| `heartbeat.interval.ms` | `10000` | без изменений в outbox LSN не двигается, и WAL растёт — heartbeat это лечит |
| `errors.tolerance` | `none` | потеря бизнес-события недопустима: лучше остановить коннектор |

## `bismar-cdc` — построчные изменения таблиц

Читает `customers`, `orders`, `order_items`, `products`, `stock`
и публикует в `cdc.public.<table>` в **Avro** со схемами в Schema Registry.

| Параметр | Значение | Почему |
|---|---|---|
| `snapshot.mode` | `initial` | bronze-слой Iceberg и broadcast state Flink нуждаются в полном начальном снимке |
| `decimal.handling.mode` | `string` | в схеме денег нет `numeric` (всё в копейках `bigint`), но настройка защищает от будущих `numeric`-колонок |
| `transforms.unwrap` | `ExtractNewRecordState` | потребителям нужна плоская строка, а не конверт `before`/`after` |
| `delete.tombstone.handling.mode` | `rewrite` | удаление приезжает как строка с `__deleted=true` — Iceberg должен видеть удаления, а не терять их |
| `add.fields` | `op,ts_ms,source.lsn,source.table` | `lsn` даёт детерминированный порядок для дедупликации в Iceberg |

## Проверка

```bash
curl -s localhost:8083/connectors | jq
curl -s localhost:8083/connectors/bismar-outbox/status | jq '.connector.state, .tasks[].state'
curl -s localhost:8083/connectors/bismar-cdc/status  | jq '.connector.state, .tasks[].state'

# Слоты репликации: их должно быть ровно два.
psql "$PG_URL" -c "select slot_name, active, wal_status from pg_replication_slots"
```
