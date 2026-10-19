# ADR-0005. Lakekeeper вместо Apache Polaris

**Статус:** принято, 19.10.2026
**Альтернатива:** Apache Polaris (incubating)

## Контекст

Нужен Iceberg REST-каталог, с которым одновременно работают Flink 2.2 (запись
bronze), Trino 484 (чтение и федеративные запросы) и Spark 4.1 (обслуживание
таблиц). Метаданные — в PostgreSQL, warehouse — в S3 (SeaweedFS).

## Решение

**Lakekeeper** 0.14.1 (`quay.io/lakekeeper/catalog`).

## Почему не Polaris

| | Lakekeeper | Apache Polaris |
|---|---|---|
| Язык / ресурсы | Rust, ~150 МБ RAM | JVM, ~1.5 ГБ RAM |
| Метаданные | PostgreSQL | PostgreSQL / встроенная |
| S3 совместимость | явная поддержка endpoint override и path-style — нужно для SeaweedFS | поддерживается, но настройка менее прямая |
| Зрелость | 0.x, активно развивается | в инкубаторе Apache |
| arm64 | есть | есть |
| Управление доступом | OIDC + собственная модель прав | OIDC |

Решающий аргумент — ресурсы и работа с не-AWS S3. Профиль `lake` и так самый
тяжёлый (~22 ГБ вместе с core и stream); каталог на Rust экономит ~1.3 ГБ.
Плюс Lakekeeper прямо документирует `s3.path-style-access` и `s3.endpoint` —
именно то, что нужно для SeaweedFS.

Проверка совместимости на 19.10.2026: Lakekeeper 0.14.1 реализует Iceberg REST
Catalog API, который понимают `iceberg-flink-runtime-2.2:1.12.0`,
`iceberg-spark-runtime-4.1_2.13:1.12.0` и Trino 484. Условие из ТЗ
«если несовместим — брать Polaris» не сработало.

## Последствия

- Версия 0.x: API каталога стабилен (это Iceberg REST), но конфигурация и модель
  прав самого Lakekeeper могут меняться между минорными версиями. Версия закреплена жёстко.
- Миграция на Polaris при необходимости недорога: оба реализуют один и тот же
  Iceberg REST API, меняется только URI каталога и способ bootstrap-а warehouse.
