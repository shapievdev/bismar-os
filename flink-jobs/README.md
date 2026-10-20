# Flink-джобы BISMAR AI OS

Четыре джобы в одном shadow jar. Точка входа — `pro.bismar.flink.MainKt`,
имя джобы передаётся первым аргументом.

| Джоба | Вход | Выход | Состояние |
|---|---|---|---|
| `sales-aggregates` | `bismar.orders.events` (Protobuf) | `marts.sales_1m`, `marts.sales_1h` | окна 1 мин / 1 ч, keyed by (категория, регион) |
| `order-enrichment` | `bismar.orders.events` + broadcast `cdc.public.customers`, `cdc.public.products` | `orders.enriched` | broadcast state справочников |
| `stock-anomalies` | `cdc.public.stock` (Avro) | `alerts.stock` + `raw.stock_alerts` | keyed state: предыдущий остаток и история убыли |
| `cdc-to-iceberg` | все топики `cdc.*` по шаблону | `bronze.cdc_events` в Iceberg | без состояния |

## Версии и почему именно они

Главное ограничение модуля — **пара «Flink ↔ коннекторы»**. На 19.10.2026
под Flink 2.3 нет сборки `flink-connector-kafka`: максимум опубликован
`5.0.0-2.2`. Поэтому взят **Flink 2.2.1** — последняя версия, для которой
есть и Kafka-коннектор, и `iceberg-flink-runtime`.

Подробно: [ADR-0013](../docs/adr/0013-flink-version-pinning.md).

Второе следствие той же проблемы: официального `flink-connector-jdbc`
под Flink 2.x нет вообще (максимум `3.4.0-1.20`). Поэтому запись в ClickHouse
идёт через собственный sink на Sink V2 API поверх официального драйвера —
`src/main/kotlin/pro/bismar/flink/sink/ClickHouseSink.kt`.

## Классы событий не генерируются

Protobuf читается через `DynamicMessage`: `KafkaProtobufDeserializer` берёт
дескриптор из Schema Registry, а поля читаются по имени через типизированные
обёртки в `serde/EventViews.kt`.

Причина: схема уже лежит в реестре и именно она источник истины. Главный
практический выигрыш — добавление поля в событие не требует пересборки
и переразвёртывания джобы, а в потоковом слое перезапуск стоит савепойнта.

Цена — нет проверки полей при компиляции. Она закрыта обёртками, которые
падают с именем отсутствующего поля:

```
SchemaMismatchException: в сообщении bismar.events.v1.OrderCreated нет поля
«region». Схема в Schema Registry разошлась с ожиданиями джобы...
```

## Сборка

Собирается в контейнере, локальный JDK не нужен:

```bash
docker compose run --rm flink-jobs-build
```

Локально (нужен JDK 21):

```bash
cd flink-jobs && ./gradlew shadowJar
```

JVM-таргет — **17**, хотя сборка идёт на JDK 21: образ кластера
`apache/flink:2.2.1-java17`, и байткод под 21 там не загрузится вообще.
За это отвечают `options.release.set(17)` и `jvmTarget = JVM_17`
в `build.gradle.kts`; оба обязаны совпадать, иначе Kotlin-плагин падает
с «Inconsistent JVM-target compatibility».

## Доступ к репозиторию Confluent

`kafka-protobuf-serializer` и `kafka-avro-serializer` **не публикуются
на Maven Central** — они берутся из `https://packages.confluent.io/maven/`.
Без доступа к этому хосту модуль не соберётся. Это отражено в troubleshooting
корневого README.

## Запуск

```bash
make up-stream              # собирает jar, поднимает кластер, отправляет джобы
scripts/flink-submit.sh all # отправить вручную
scripts/flink-submit.sh stock-anomalies --restart  # перезапуск с савепойнтом
```

Перезапуск делается **с савепойнтом**, а не через cancel: иначе состояние
окон и broadcast-справочников теряется, и агрегаты считаются заново
с начала топика.

## Проверка

```bash
make smoke-stream
```

Smoke-тест проверяет не «джобы запущены», а два свойства из ТЗ:
аномалия доезжает до `alerts.stock` не позже 10 секунд, и перезапуск
TaskManager под нагрузкой не создаёт дублей в витрине.

Вручную:

```bash
# состояние джоб и чекпоинтов
curl -s localhost:8091/jobs/overview | jq '.jobs[] | {name, state}'

# чекпоинты конкретной джобы
JID=$(curl -s localhost:8091/jobs/overview | jq -r '.jobs[0].jid')
curl -s "localhost:8091/jobs/$JID/checkpoints" | jq '.counts'

# дубли в алертах: эти два числа должны совпадать
docker compose exec clickhouse clickhouse-client -q "
  SELECT count() AS total, count(DISTINCT event_id) AS unique FROM raw.stock_alerts"
```

## Как обеспечивается exactly-once

Четыре механизма, и каждый закрывает свою часть:

1. **Чекпоинты** (`EXACTLY_ONCE`, каждые 30 с в S3) — восстановление
   состояния и смещений Kafka из согласованного снимка.
2. **Транзакционный Kafka-sink** (`DeliveryGuarantee.EXACTLY_ONCE`) —
   записи в `alerts.stock` и `orders.enriched` коммитятся вместе
   с чекпоинтом.
3. **Идемпотентность записи в ClickHouse** — ClickHouse не поддерживает
   распределённые транзакции, поэтому двухфазный коммит невозможен
   в принципе. Вместо него: `ReplacingMergeTree` с версией, детерминированный
   `event_id` (UUID от «вид аномалии + позиция + момент наблюдения»)
   и `insert_deduplicate=1` в профиле пользователя.
4. **Коммит Iceberg привязан к чекпоинту** — снапшот таблицы появляется
   ровно тогда, когда чекпоинт успешен.

То есть в ClickHouse при восстановлении строка может быть вставлена
повторно, но запрос с `FINAL` и фоновый мерж её схлопнут. Именно это
и проверяет `smoke-stream`, сверяя `count()` с `count(DISTINCT event_id)`.
