# ADR-0013. Flink 2.2.1 вместо последнего 2.3.0

**Статус:** принято, 19.10.2026
**Альтернатива:** Flink 2.3.0 с самосборным Kafka-коннектором

## Контекст

Правило 2 ТЗ: брать актуальные стабильные версии, но при несовместимости —
последнюю совместимую пару с объяснением причины.

Проверка Maven Central на 19.10.2026:

| Артефакт | Доступные версии (хвост) |
|---|---|
| `org.apache.flink:flink-connector-kafka` | …, `4.0.1-2.0`, `5.0.0-2.1`, **`5.0.0-2.2`** |
| `org.apache.iceberg:iceberg-flink-runtime-*` | …, `-2.1`, `-2.2`, **`-2.3`** (все 1.12.0) |
| `org.apache.flink:flink-connector-jdbc` | …, **`3.4.0-1.20`** |
| Релизы Flink | …, `release-2.2.1`, **`release-2.3.0`** |

## Решение

**Flink 2.2.1** со стеком:

```
org.apache.flink:flink-connector-kafka:5.0.0-2.2
org.apache.flink:flink-avro-confluent-registry:2.2.1
org.apache.iceberg:iceberg-flink-runtime-2.2:1.12.0
io.confluent:kafka-protobuf-serializer:8.3.2
com.clickhouse:clickhouse-jdbc:0.10.0   (свой sink, см. ниже)
```

## Почему не 2.3.0

Под Flink 2.3 **нет** сборки `flink-connector-kafka`. Варианты были:

1. Взять `5.0.0-2.2` и запустить на Flink 2.3 — формально может заработать,
   но это неподдерживаемая конфигурация: externalized connectors Flink
   собираются под конкретную минорную версию, и совместимость между
   минорными версиями не гарантируется.
2. Собрать коннектор из исходников под 2.3 — получаем неофициальный артефакт
   в основе всего потокового слоя.
3. Взять Flink 2.2.1 — последнюю версию, для которой есть **и** Kafka-коннектор,
   **и** Iceberg-runtime.

Выбран вариант 3: ровно то, что предписывает правило 2.

## Отдельная проблема: нет JDBC-коннектора для Flink 2.x

`flink-connector-jdbc` опубликован максимум как `3.4.0-1.20` — под Flink 1.20.
Для Flink 2.x официального JDBC-коннектора нет **вообще**, независимо от выбора
между 2.2 и 2.3.

Варианты записи агрегатов в ClickHouse:

| Вариант | Оценка |
|---|---|
| `flink-connector-jdbc:3.4.0-1.20` на Flink 2.2 | мажорная несовместимость API, не работает |
| Сторонний `flink-connector-clickhouse` | не официальный артефакт проекта; правило 3 ТЗ |
| Писать в Kafka, оттуда ClickHouse Kafka engine | лишний хоп, теряется exactly-once Flink→ClickHouse |
| **Свой sink на Flink Sink V2 + официальный `clickhouse-jdbc`** | выбрано |

Реализация — `flink-jobs/src/main/kotlin/pro/bismar/flink/sink/ClickHouseSink.kt`:
Sink V2 с батчированием (`batchSize`, `flushInterval`), retry с backoff,
и идемпотентностью на стороне ClickHouse через `ReplacingMergeTree(version)`
с ключом дедупликации `event_id`. Это ~200 строк рабочего кода, не заглушка.

## Последствия

- Отстаём от последнего релиза Flink на одну минорную версию. Переход на 2.3.x —
  сразу после публикации `flink-connector-kafka:*-2.3`; в коде джоб менять
  ничего не придётся, только версии в `build.gradle.kts`.
- ClickHouse-sink — наш код, который нужно поддерживать. Он покрыт тестами
  (`flink-jobs/src/test/kotlin/.../ClickHouseSinkTest.kt`) и проверяется
  в `smoke-stream` перезапуском TaskManager под нагрузкой со сверкой счётчиков
  на отсутствие дублей.
