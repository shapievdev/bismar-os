# ADR-0011. Protobuf для бизнес-событий, Avro для CDC

**Статус:** принято, 19.10.2026
**Альтернатива:** один формат для всего (только Avro или только Protobuf)

## Контекст

В Kafka приходят два принципиально разных потока:

1. **Бизнес-события** от сервисов: `OrderCreated`, `OrderConfirmed`, `StockReserved`.
   Это контракт между командами. Их читают Flink-джобы, ClickHouse и другие сервисы.
2. **CDC-события** от Debezium: построчные изменения `orders`, `products`,
   `customers`, `stock`. Их форма определяется схемой таблицы, а не договорённостью.

## Решение

- Бизнес-события — **Protobuf**, схемы в `proto/bismar/events/v1/`,
  регистрируются в Schema Registry.
- CDC — **Avro** через `AvroConverter` Debezium, схемы Debezium генерирует сам.
- Совместимость в Schema Registry — `BACKWARD` для обоих.

## Почему не один формат

**Почему бизнес-события именно Protobuf:**

- Схемы уже лежат в `proto/` рядом с описанием gRPC-сервисов — один источник истины,
  одна кодогенерация (`buf generate`), один линтер (`buf lint`), одна проверка
  совместимости (`buf breaking`) **в CI, до публикации**.
- `OrderCreated` переиспользует те же сообщения (`Money`, `OrderItem`), что и
  gRPC-методы. На Avro пришлось бы описать их второй раз и следить за синхронностью руками.
- Go- и TypeScript-код события получается тот же, что для gRPC — никакого второго
  слоя маппинга.

**Почему CDC именно Avro:**

- `AvroConverter` — родной и самый обкатанный путь Debezium: он корректно
  раскладывает `before`/`after`/`source`, типы Postgres (`numeric`, `timestamptz`,
  `jsonb`) и эволюцию схемы при `ALTER TABLE`.
- `ProtobufConverter` в Debezium существует, но типы Postgres отображает беднее
  (например, `numeric` произвольной точности), и эволюция схемы при DDL работает хуже.
- Схема CDC-события **не является** контрактом, который мы проектируем: это
  производная от схемы таблицы. Описывать её вручную в `.proto` означало бы
  поддерживать копию схемы БД — ровно то, чего CDC позволяет избежать.
- Flink читает Avro с Schema Registry штатным `flink-avro-confluent-registry`.

## Последствия

- В Flink-джобах два десериализатора: Protobuf (через
  `kafka-protobuf-serializer` из репозитория Confluent) и Avro. Это ~40 строк
  в `flink-jobs/src/main/kotlin/pro/bismar/flink/serde/`.
- В ClickHouse два формата для Kafka engine: `Protobuf` (с `format_schema`)
  и `AvroConfluent` (с `format_avro_schema_registry_url`). Оба настроены
  в `data/clickhouse/ddl/02_kafka_engine.sql`.
- `kafka-protobuf-serializer` не лежит на Maven Central — нужен доступ
  к `packages.confluent.io`. Отражено в README (troubleshooting).
- Выигрыш: изменение бизнес-события ломает сборку в CI (`buf breaking`),
  а не потребителя в проде.
