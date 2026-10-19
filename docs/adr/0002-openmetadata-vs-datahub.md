# ADR-0002. OpenMetadata вместо DataHub

**Статус:** принято, 19.10.2026
**Альтернатива:** DataHub

## Контекст

Нужен каталог данных: метаданные, lineage от Citus до витрины, владельцы, домены
(commerce / logistics / finance), контракты и **проверки качества**.

## Решение

**OpenMetadata** 2.0.5 (сервер + OpenSearch + ingestion).

## Почему не DataHub

| | OpenMetadata | DataHub |
|---|---|---|
| Качество данных | встроенный Data Quality: тесты, suite-ы, алерты, история прогонов | нет; нужен внешний Great Expectations + интеграция |
| Архитектура | 1 сервис + OpenSearch + Postgres | GMS + frontend + Kafka + Elasticsearch + (опц.) Neo4j |
| RAM локально | ~4 ГБ | ~8 ГБ |
| Ingestion | YAML-workflow, запускается как обычный контейнер | требует отдельный executor |
| Контракты | поддержка data contracts из коробки | через расширения модели |
| Гибкость модели метаданных | фиксированная модель сущностей | богатая расширяемая модель (aspects) |

Решающий аргумент — **качество данных**. По ТЗ `make break-data` должен ловиться
двумя способами: падением dbt tests и алертом в каталоге. В OpenMetadata это
встроенный Data Quality, в DataHub пришлось бы поднимать ещё Great Expectations
и писать интеграцию.

Второй аргумент — ресурсы: DataHub требует собственную Kafka, а у нас Kafka уже
занята бизнес-событиями; делить её с метаданными каталога — лишняя связанность.

## Последствия

- Модель метаданных OpenMetadata менее расширяема; специфичные для «Бисмар»
  атрибуты идут в custom properties, а не в собственные aspect-ы.
- Привязка к OpenSearch 2.19 (не 3.x) — ограничение совместимости версии 2.0.x.
- Lineage из Kafka-топиков OpenMetadata строит по Schema Registry, но не выводит
  автоматически связь «топик → Flink-джоба → ClickHouse»: эта связь описана вручную
  в `governance/openmetadata/lineage/`.
