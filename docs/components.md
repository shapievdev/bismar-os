# Компоненты BISMAR AI OS

Для каждой технологии: что это, зачем нужна именно здесь, где лежит в репозитории,
как проверить, что работает.

Версии — в [`VERSIONS.md`](../VERSIONS.md). Решения по выбору — в [`adr/`](adr/).

---

## Языки и контракты

### Go

- **Что:** основной язык сервисов.
- **Зачем:** бизнес-логика B2B-заказов — это много I/O и мало вычислений; нужны
  быстрый старт, дешёвые горутины и один статический бинарник на сервис.
- **Где:** `services/`. Один модуль, бинарники в `services/*/cmd/main.go`,
  общий код в `services/pkg/`.
- **Проверить:** `make test-go && make lint-go`

### ConnectRPC

- **Что:** реализация gRPC, которая на одном порту отдаёт и gRPC, и gRPC-Web, и обычный
  HTTP/JSON (`POST /bismar.orders.v1.OrderService/CreateOrder`).
- **Зачем:** браузеру из Next.js не нужен ни gRPC-Web-прокси (Envoy), ни отдельный
  REST-слой: `api-gateway` отдаёт JSON по тем же схемам, по которым сервисы общаются
  между собой по gRPC. Одна схема — ноль ручного маппинга.
- **Где:** `services/pkg/transport/`, обработчики в `services/*/`, клиент в `web/lib/api/`.
- **Проверить:**
  ```bash
  curl -s localhost:8010/bismar.catalog.v1.CatalogService/ListProducts \
    -H 'Content-Type: application/json' -H "Authorization: Bearer $TOKEN" -d '{"limit":3}' | jq
  ```
- **ADR:** [0006-connectrpc.md](adr/0006-connectrpc.md)

### buf + Protobuf

- **Что:** схемы gRPC-сервисов и бизнес-событий, кодогенерация, линт и проверка
  обратной совместимости.
- **Зачем:** схема события — публичный контракт. `buf breaking` в CI не даёт
  сломать потребителей (Flink-джобы, ClickHouse, другие сервисы).
- **Где:** `proto/bismar/<domain>/v1/`, `proto/buf.yaml`, `proto/buf.gen.yaml`.
  Сгенерированный Go — `services/gen/`, TypeScript — `web/lib/gen/`.
- **Проверить:** `make lint-proto && make generate && git diff --exit-code services/gen`

### Kotlin

- **Что:** язык Flink-джоб.
- **Зачем:** Flink DataStream API — это JVM; Kotlin даёт null-safety и data-классы
  там, где на Java получается многословно, без потери доступа к API.
- **Где:** `flink-jobs/src/main/kotlin/pro/bismar/flink/`.
- **Проверить:** `make lint-kotlin` (нужен JDK 21)

### TypeScript + Next.js

- **Что:** веб-интерфейс.
- **Зачем:** в исходном стеке фронтенда не было — добавлен, потому что «одобрить заказ»
  и «чат с директором» нужны человеку, а не только API.
- **Где:** `web/`. App Router, серверные компоненты для запросов к Cube,
  Auth.js для OIDC Keycloak.
- **Проверить:** `make lint-ts`, затем http://localhost:3000

### Python

- **Что:** ML и оркестрация.
- **Где:** `ml/` (Feast, прогноз спроса, индексатор знаний, LLM-заглушка),
  `data/orchestration/` (Dagster), `data/dbt/` (dbt).
- **Проверить:** `make lint-python && make test-python`

---

## Рабочие БД

### PostgreSQL + Citus

- **Что:** PostgreSQL с расширением Citus: координатор + воркеры, таблицы шардируются
  по ключу распределения.
- **Зачем:** заказы растут линейно с оборотом, и почти все запросы идут по клиенту.
  Распределение `orders` по `customer_id` даёт co-location `orders` и `order_items`:
  join внутри одного шарда, без сетевого обмена. Справочники (`products`, `warehouses`,
  `sales_plan`) сделаны reference-таблицами — они реплицируются на все узлы,
  поэтому join справочника с распределённой таблицей тоже локальный.
- **Где:** образ — `deploy/compose/images/citus/Dockerfile`, миграции —
  `services/migrations/` (goose), конфиг — `deploy/compose/conf/citus/`.
- **Схема:**

  | Таблица | Тип в Citus | Ключ распределения |
  |---|---|---|
  | `products` | reference | — |
  | `warehouses` | reference | — |
  | `managers` | reference | — |
  | `sales_plan` | reference | — |
  | `customers` | distributed | `customer_id` |
  | `orders` | distributed | `customer_id` |
  | `order_items` | distributed | `customer_id` |
  | `stock` | distributed | `warehouse_id` |
  | `stock_ledger` | distributed | `warehouse_id` |
  | `orders_outbox` | **local** (только координатор) | — |

- **Проверить:**
  ```bash
  psql "$PG_URL" -c "select logicalrelid, partmethod, colocationid from pg_dist_partition;"
  psql "$PG_URL" -c "select nodename, nodeport from pg_dist_node;"
  ```
- **CDC:** `citus.enable_change_data_capture` включён, но outbox — локальная таблица;
  причины в [ADR-0012](adr/0012-citus-cdc-outbox.md).

### goose

- **Что:** миграции SQL с версионированием.
- **Зачем:** Citus требует выполнять `create_distributed_table` после `CREATE TABLE`,
  а некоторые операции — вне транзакции. goose даёт явный контроль (`-- +goose NO TRANSACTION`),
  чего не дают ORM-миграции.
- **Где:** `services/migrations/*.sql`.
- **Проверить:** `make migrate` → `psql "$PG_URL" -c "select * from goose_db_version;"`

### YDB

- **Что:** распределённая БД с горизонтальным масштабированием и строгими транзакциями.
- **Зачем здесь:** журнал движений остатков (`stock_ledger`) — это append-only поток
  с высоким темпом записи и запросами «последние N по SKU». Такой профиль нагрузки —
  то, под что YDB спроектирована. Профиль `ydb` позволяет сравнить её с Postgres
  на одинаковом интерфейсе.
- **Где:** интерфейс `services/pkg/ledger/ledger.go`,
  реализации `ledger_postgres.go` и `ledger_ydb.go`, выбор — `STOCK_LEDGER_BACKEND`.
- **Проверить:** `make up-ydb && make smoke-ydb`, бенчмарк — `scripts/bench-ledger.sh`.
- **Внимание:** образ `local-ydb` только amd64; на Apple Silicon идёт через эмуляцию.

### Valkey

- **Что:** форк Redis под управлением Linux Foundation.
- **Зачем:** кэш карточек товаров и цен в `catalog-svc` (TTL 60 с, инвалидация по CDC),
  а также online store для Feast. Один протокол — два потребителя.
- **Где:** `services/pkg/cache/`, `services/catalog-svc/internal/`,
  `ml/feature_repo/feature_store.yaml`.
- **Проверить:**
  ```bash
  docker compose exec valkey valkey-cli -a "$VALKEY_PASSWORD" --scan --pattern 'catalog:*' | head
  ```

---

## Приём событий

### Apache Kafka (KRaft)

- **Что:** журнал событий. Без ZooKeeper — метаданные в самой Kafka.
- **Зачем:** единая точка, через которую проходят **все** изменения: и бизнес-события
  от сервисов, и построчные изменения таблиц от Debezium. Любой новый потребитель
  (новая витрина, новая ML-фича) подключается без изменений в сервисах.
- **Где:** `deploy/compose/conf/kafka/`, топики — `scripts/kafka-topics.sh`,
  прод-манифест — `deploy/k8s/platform/strimzi/`.
- **Топики:**

  | Топик | Формат | Партиции | Кто пишет |
  |---|---|---|---|
  | `bismar.orders.events` | Protobuf | 6 | Debezium (outbox router) |
  | `bismar.stock.events` | Protobuf | 6 | Debezium (outbox router) |
  | `cdc.public.orders` | Avro | 6 | Debezium (CDC) |
  | `cdc.public.order_items` | Avro | 6 | Debezium (CDC) |
  | `cdc.public.products` | Avro | 3 | Debezium (CDC) |
  | `cdc.public.customers` | Avro | 3 | Debezium (CDC) |
  | `cdc.public.stock` | Avro | 6 | Debezium (CDC) |
  | `orders.enriched` | Protobuf | 6 | Flink `order-enrichment` |
  | `alerts.stock` | Protobuf | 3 | Flink `stock-anomalies` |

- **Проверить:** Kafka UI http://localhost:8086, либо
  ```bash
  docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
  ```

### Confluent Schema Registry

- **Что:** реестр схем с проверкой совместимости.
- **Зачем:** совместимость `BACKWARD` означает, что новый потребитель читает старые
  сообщения. Это позволяет обновлять Flink-джобы и ClickHouse-схемы независимо от сервисов.
- **Где:** `deploy/compose/docker-compose.yml`, регистрация Protobuf-схем —
  `scripts/register-schemas.sh`.
- **Проверить:**
  ```bash
  curl -s localhost:8081/subjects | jq
  curl -s localhost:8081/config | jq      # {"compatibilityLevel":"BACKWARD"}
  ```

### Debezium на Kafka Connect

- **Что:** CDC из PostgreSQL через логическую репликацию.
- **Зачем:** два разных дела одним инструментом:
  1. **Outbox Event Router** — превращает строку `orders_outbox` в событие
     `bismar.orders.events` с ключом `aggregate_id` и payload из колонки.
     Это и есть гарантия «событие не потеряется, если сервис упал».
  2. **CDC таблиц** — построчные изменения `orders`, `products`, `customers`, `stock`
     в топики `cdc.*`; из них Flink строит обогащение и bronze-слой Iceberg.
- **Где:** конфиги коннекторов — `deploy/compose/conf/connect/*.json`,
  регистрация — `scripts/register-connectors.sh`.
- **Проверить:**
  ```bash
  curl -s localhost:8083/connectors | jq
  curl -s localhost:8083/connectors/bismar-outbox/status | jq '.connector.state, .tasks[].state'
  ```

### Kafka UI (kafbat)

- **Что:** веб-интерфейс к Kafka и Schema Registry.
- **Зачем:** вспомогательный инструмент — посмотреть сообщение глазами при отладке.
  В прод-профиле не разворачивается.
- **Проверить:** http://localhost:8086

---

## Потоковая обработка

### Apache Flink

- **Что:** stateful-обработка потоков с exactly-once.
- **Зачем:** оконные агрегаты и поиск аномалий требуют состояния и корректности при
  перезапуске. Kafka engine в ClickHouse этого не даёт — он умеет только «вставить как есть».
- **Версия:** 2.2.1 — последняя, под которую есть **и** Kafka-коннектор, **и** Iceberg-runtime
  (см. VERSIONS.md, решение №1).
- **Где:** `flink-jobs/`, конфиг кластера — `deploy/compose/conf/flink/`,
  прод — `deploy/k8s/platform/flink-operator/`.
- **Джобы:**

  | Джоба | Вход | Выход | Состояние |
  |---|---|---|---|
  | `sales-aggregates` | `bismar.orders.events`, `cdc.public.products` | ClickHouse `marts.sales_1m`, `marts.sales_1h` | окна 1 мин / 1 час, keyed by (category, region) |
  | `order-enrichment` | `bismar.orders.events` + broadcast `cdc.public.customers`, `cdc.public.products` | `orders.enriched` | broadcast state справочников |
  | `stock-anomalies` | `cdc.public.stock`, `bismar.orders.events` | `alerts.stock` → ClickHouse | keyed state по (sku, warehouse): остаток, скорость продаж |
  | `cdc-to-iceberg` | все топики `cdc.*` | Iceberg `bronze.*` | Dynamic Iceberg Sink |

- **Exactly-once:** checkpoints каждые 30 с в `s3a://bismar-flink-checkpoints`,
  транзакционный Kafka sink (`DeliveryGuarantee.EXACTLY_ONCE`),
  запись в ClickHouse идемпотентна за счёт `ReplacingMergeTree(version)` и ключа
  дедупликации `(event_id)`.
- **Проверить:** Flink UI http://localhost:8091 → Checkpoints; `make smoke-stream`
  перезапускает TaskManager под нагрузкой и сверяет счётчики на отсутствие дублей.

---

## Аналитика

### ClickHouse

- **Что:** колоночная СУБД для аналитики в реальном времени.
- **Зачем:** табло и алерты должны отвечать за миллисекунды на десятках миллионов строк.
- **Где:** DDL — `data/clickhouse/ddl/`, разделено на:
  - `01_databases.sql` — базы `raw` и `marts`;
  - `02_kafka_engine.sql` — Kafka engine + materialized views (стартовый режим);
  - `03_flink_targets.sql` — целевые таблицы для Flink (`ReplacingMergeTree`);
  - `04_ttl.sql` — TTL 90 дней на `raw.*`.
- **Два режима приёма** переключаются `CLICKHOUSE_INGEST_MODE`:
  `kafka_engine` (работает без Flink, этап 1) и `flink` (этап 2).
- **Проверить:**
  ```bash
  docker compose exec clickhouse clickhouse-client -q "select count() from raw.orders_events"
  docker compose exec clickhouse clickhouse-client -q "select * from system.kafka_consumers format Vertical"
  ```

### SeaweedFS (S3)

- **Что:** распределённое объектное хранилище с S3-совместимым API.
- **Зачем:** нужен S3 для Iceberg, чекпоинтов Flink и артефактов MLflow.
  MinIO исключён — community edition не развивается и не публикует образы
  ([ADR-0007](adr/0007-seaweedfs-instead-of-minio.md)).
- **Где:** `deploy/compose/conf/seaweedfs/`, создание бакетов — `scripts/s3-init.sh`.
- **Проверить:**
  ```bash
  aws --endpoint-url http://localhost:8333 s3 ls
  ```

### Apache Iceberg + Lakekeeper

- **Что:** табличный формат с ACID, time travel и эволюцией схемы; Lakekeeper — REST-каталог.
- **Зачем:** Iceberg даёт одну копию данных для Flink (запись), Trino (федеративные запросы)
  и Spark (тяжёлые расчёты). REST-каталог нужен, чтобы все три видели одни и те же
  метаданные без общего Hive Metastore.
- **Где:** конфиг каталога — `deploy/compose/conf/lakekeeper/`,
  bootstrap warehouse — `scripts/lakekeeper-init.sh`.
- **Слои:** `bronze.*` (сырые CDC от Flink) → `silver.*` → `gold.*` (dbt target `trino`).
- **Проверить:**
  ```bash
  curl -s localhost:8181/catalog/v1/config | jq
  curl -s localhost:8181/catalog/v1/bismar/namespaces | jq
  ```
- **ADR:** [0005-lakekeeper-vs-polaris.md](adr/0005-lakekeeper-vs-polaris.md)

### Trino

- **Что:** распределённый SQL-движок для федеративных запросов.
- **Зачем:** один запрос поверх Iceberg + ClickHouse + PostgreSQL — например, сверить
  витрину в ClickHouse с историей в Iceberg одним SQL. Это же использует `smoke-lake`.
- **Где:** каталоги — `deploy/compose/conf/trino/catalog/{iceberg,clickhouse,postgresql}.properties`.
- **Проверить:**
  ```bash
  docker compose exec trino trino --execute "show catalogs"
  docker compose exec trino trino --execute \
    "select count(*) from iceberg.bronze.orders"
  ```

### Apache Spark

- **Что:** батч-движок.
- **Зачем:** обслуживание Iceberg (`rewrite_data_files`, `expire_snapshots`) — это
  процедуры Iceberg, которые вызываются именно из Spark; плюс тяжёлые исторические
  пересчёты, которые не стоит гонять через Trino.
- **Версия:** 4.1.3 — последняя, под которую Iceberg 1.12 публикует runtime.
- **Где:** `data/spark/jobs/` (maintenance, backfill), submit — `scripts/spark-submit.sh`.
- **Проверить:** http://localhost:8089, затем
  ```bash
  scripts/spark-submit.sh maintenance
  ```

### Apache Cloudberry (профиль `mpp`, опционально)

- **Что:** MPP-хранилище, форк Greenplum (Apache Incubator).
- **Зачем:** классический MPP-DWH остаётся востребованным там, где нужны сложные
  многотабличные join-ы на терабайтах с предсказуемым планом и привычный для аналитиков
  PostgreSQL-диалект. Здесь он демонстрирует загрузку gold-витрин из Iceberg/S3.
- **Где:** сборка — `scripts/cloudberry-build.sh`, загрузка — `data/spark/jobs/load_cloudberry.py`
  (Spark JDBC).
- **Проверить:** `make up-mpp && make smoke-mpp` — сверяет одну и ту же витрину
  в Cloudberry и Trino.
- **ADR:** [0009-cloudberry-vs-arenadata.md](adr/0009-cloudberry-vs-arenadata.md)

---

## Метрики как код

### dbt

- **Что:** трансформации SQL с тестами, контрактами и lineage.
- **Зачем:** витрины должны быть кодом в git, а не SQL в чьём-то блокноте.
  `contract: enforced` на витринах означает, что изменение типа колонки падает
  при сборке, а не у потребителя.
- **Где:** `data/dbt/`. Два target-а: `clickhouse` (оперативные витрины) и `trino`
  (исторические по Iceberg). `profiles.yml` берёт пароли из переменных окружения.
- **Модели:**

  | Слой | Модели |
  |---|---|
  | staging (ClickHouse) | `stg_orders`, `stg_order_items`, `stg_products`, `stg_customers`, `stg_stock` |
  | marts (ClickHouse) | `fct_sales_daily`, `dim_product`, `dim_customer`, `fct_stock_current`, `fct_plan_execution` |
  | silver (Trino/Iceberg) | `slv_orders`, `slv_order_items`, `slv_stock_movements` |
  | gold (Trino/Iceberg) | `gld_sales_monthly`, `gld_sales_yoy`, `gld_seasonality` |

- **Тесты:** `not_null`, `unique`, `relationships` (FK заказ→клиент, позиция→товар),
  `accepted_values` (статусы заказа, регионы).
- **Проверить:** `make lint-dbt` (parse без БД), `make dbt-build` (полная сборка с тестами).

### Cube

- **Что:** семантический слой: один раз описанные метрики отдаются по REST/GraphQL/SQL.
- **Зачем:** главный инвариант платформы — выручка считается **один раз**.
  Web, Grafana и AI-директор обращаются к Cube, а не к SQL. Плюс Cube делает
  row-level security из JWT, поэтому ограничение «менеджер видит только своих»
  не дублируется в трёх местах.
- **Где:** `data/cube/model/cubes/*.yml`, `data/cube/model/views/*.yml`,
  security context — `data/cube/cube.js`.
- **Метрики:** выручка, число заказов, средний чек, маржа (по себестоимости),
  выполнение плана, оборачиваемость остатков.
- **RLS:**
  ```
  sales_manager                → customers.manager_id = securityContext.manager_id
  commercial/finance/logistics → customers.region     = securityContext.region
  ceo, analyst                 → без фильтра
  ```
- **pre-aggregations:** материализуются в Cube Store (`refreshKey` 1 минута для
  оперативных, 1 час для исторических).
- **Проверить:**
  ```bash
  TOKEN=$(scripts/kc-token.sh manager1)
  curl -s -H "Authorization: $TOKEN" \
    'http://localhost:4000/cubejs-api/v1/load?query={"measures":["sales.revenue"]}' | jq
  ```
  `smoke-core` сверяет этот результат с прямым SQL к ClickHouse.

---

## Оркестрация

### Dagster

- **Что:** оркестратор, построенный вокруг **ассетов** (данных), а не задач.
- **Зачем:** витрина — это ассет с известным lineage; Dagster знает, что
  `fct_sales_daily` зависит от `stg_orders`, и materialize-ит только нужное.
  `dagster-dbt` превращает каждую dbt-модель в ассет автоматически.
- **Где:** `data/orchestration/bismar_dagster/` — code location, assets, schedules, sensors.
- **Содержимое:** ассеты dbt для обоих target-ов, Spark-джоба обслуживания Iceberg,
  `feast materialize`, расписания (ночная сборка), сенсор на появление новых партиций
  в Iceberg.
- **Вход:** через `oauth2-proxy` с OIDC Keycloak (у Dagster OSS нативного OIDC нет).
- **Проверить:** http://localhost:3002, затем `make dbt-build` через Dagster:
  ```bash
  docker compose exec dagster dagster asset materialize --select '*' -m bismar_dagster
  ```
- **ADR:** [0001-dagster-vs-airflow.md](adr/0001-dagster-vs-airflow.md)

### Temporal

- **Что:** движок долгоживущих бизнес-процессов с durable execution.
- **Зачем:** «зарезервировать остаток → дождаться одобрения коммерческого директора →
  подтвердить заказ» может занять часы. Это не задача для очереди и не для cron:
  нужно состояние, которое переживает перезапуск, таймауты на каждом шаге и
  человеческий сигнал в середине.
- **Где:** воркер — `services/workflows/`, workflow `OrderFulfillment`,
  activities — вызовы `stock-svc` и `orders-svc`. Schedule утренних сводок
  AI-директоров — `services/workflows/internal/schedules/`.
- **Проверить:** Temporal UI http://localhost:8085 → Workflows. Сценарий одобрения —
  `smoke-core`: создаёт заказ выше порога, проверяет состояние `WaitingForApproval`,
  отправляет сигнал, проверяет `Completed`.

---

## AI / ML

### LiteLLM proxy

- **Что:** OpenAI-совместимый шлюз к любым LLM-бэкендам.
- **Зачем:** сервисы знают только алиасы `bismar-chat` и `bismar-embed`.
  Чем они обслуживаются — vLLM на GPU, внешний провайдер или детерминированная
  заглушка — вопрос конфигурации, а не кода. Плюс шлюз даёт лимиты,
  логирование запросов и учёт токенов по сервисам в одном месте.
- **Где:** `deploy/compose/conf/litellm/config.yaml`.
- **Маршрутизация:**

  | Алиас | `LLM_BACKEND_MODE=stub` | `=openai` | `=vllm` (профиль gpu) |
  |---|---|---|---|
  | `bismar-chat` | `llm-stub` | внешний провайдер | vLLM instruct-модель |
  | `bismar-embed` | `llm-stub` (CPU, e5-small) | внешний провайдер | vLLM multilingual-e5-large |

- **Проверить:**
  ```bash
  curl -s localhost:4001/v1/models -H "Authorization: Bearer $LITELLM_MASTER_KEY" | jq
  curl -s localhost:4001/metrics | grep litellm_
  ```

### vLLM (профиль `gpu`)

- **Что:** inference-движок с PagedAttention и OpenAI-совместимым API.
- **Зачем:** для прода нужен контроль над моделью и данными — запросы AI-директоров
  содержат коммерческие метрики, выносить их во внешний API нельзя.
- **Где:** `deploy/compose/docker-compose.yml`, профиль `gpu`.
- **Модели:** chat — instruct-модель с хорошим русским под 1 GPU 16–24 ГБ
  (по умолчанию `Qwen/Qwen3-14B-Instruct`, AWQ-квантизация);
  эмбеддинги — `intfloat/multilingual-e5-large`.
- **Без GPU:** см. «Честные заглушки» в README.
- **Проверить:** `curl -s localhost:8200/v1/models | jq`

### Qdrant

- **Что:** векторная БД.
- **Зачем:** база знаний — регламенты компании. AI-директор обязан отвечать
  **со ссылкой на документ**, а не из памяти модели; для этого нужен поиск по смыслу
  с метаданными (документ, раздел, версия).
- **Где:** коллекция `knowledge`, индексатор — `ml/indexer/`, документы — `docs/knowledge/`.
- **Проверить:**
  ```bash
  curl -s localhost:6333/collections/knowledge | jq '.result.points_count'
  ```
- **ADR:** [0003-qdrant-vs-milvus.md](adr/0003-qdrant-vs-milvus.md)

### MLflow

- **Что:** трекинг экспериментов и Model Registry.
- **Зачем:** модель прогноза спроса влияет на закупки; нужно знать, какая версия
  сейчас в инференсе, на каких данных обучена и какие метрики показала.
- **Где:** backend store — PostgreSQL, артефакты — S3 (`bismar-mlflow`),
  обучение — `ml/demand_forecast/train.py`.
- **Проверить:** http://localhost:5001 → Models → `demand_forecast`, алиас
  `production`. Алиасы, а не устаревшие stages: алиас получает только версия,
  обошедшая развёрнутую по MAE (`train.py`), поэтому реестр отвечает на вопрос
  «что развёрнуто», а не «что пробовали».

### Feast

- **Что:** feature store: одни и те же признаки для обучения и инференса.
- **Зачем:** главная ошибка в продовом ML — обучили на одних признаках, в инференсе
  считают другими. Feast убирает этот класс ошибок: offline store (Trino/Iceberg)
  и online store (Valkey) наполняются из одних определений.
- **Где:** `ml/feature_repo/`: сущности `sku` и `customer`; признаки — продажи за 7 и 30
  дней, частота заказов, средний чек. Сами признаки считает dbt в gold-слое
  (`gld_sku_features_daily`, `gld_customer_features_daily`) и покрывает там
  контрактами и тестами — Feast их не пересчитывает, а доставляет.
- **`feature_store.yaml` собирается из шаблона** при старте контейнера
  (`scripts/feast-render.sh`): в нём пароль Valkey, поэтому готового файла
  в git нет.
- **Проверить:**
  ```bash
  make feast-materialize          # feast apply + materialize-incremental
  curl -s localhost:8300/ready    # сервинг видит online store и модель
  ```

### demand_forecast

- **Что:** baseline-модель прогноза спроса + FastAPI-инференс.
- **Где:** `ml/demand_forecast/` — `train.py` (история из Iceberg через Trino,
  логирование в MLflow), `serve.py` (FastAPI, признаки из Feast online store).
- **Порядок запуска:** `make dbt-build` (gold-слой) → `make feast-materialize`
  (признаки в Valkey) → `make train-forecast` (обучение и регистрация).
  Без признаков `/predict` отвечает 404 с объяснением, а не нулём: прогноз
  «спроса нет» по неизвестному артикулу — ровно та ошибка, которая выглядит
  как ответ.
- **Проверить:** http://localhost:8300/docs, затем
  ```bash
  curl -s -X POST localhost:8300/predict -H 'content-type: application/json' \
    -d '{"sku":"SKU-000001","horizon_days":14}' | jq
  ```

### ai-directors-svc

- **Что:** агентный цикл с tool calling поверх LLM-шлюза.
- **Зачем:** директор задаёт вопрос словами, а ответ должен опираться на те же цифры,
  что в дашборде, и на те же регламенты, что в базе знаний.
- **Где:** `services/ai-directors-svc/`.
- **Директора и их инструменты:**

  | Директор | Системный промпт | Инструменты | Сервисная учётка Keycloak |
  |---|---|---|---|
  | Коммерческий | выручка, маржа, план, клиенты | `query_metrics`, `search_knowledge`, `forecast_demand`, `propose_action` | `svc-commercial-director` (роль `commercial_director`) |
  | Финансовый | маржа, себестоимость, дебиторка | `query_metrics`, `search_knowledge`, `propose_action` | `svc-finance-director` |
  | Логистики | остатки, оборачиваемость, аномалии | `query_metrics`, `search_knowledge`, `forecast_demand`, `propose_action` | `svc-logistics-director` |

- **Ограничение:** `propose_action` не выполняет действие, а создаёт строку
  в `agent_proposals` и Temporal workflow `AgentProposal`, который ждёт сигнала
  до трёх суток. Решение принимается на странице «Предложения» в web
  (`/proposals`) или через `DecideProposal`. Выполняет одобренное действие тот же
  workflow — поэтому решение переживает перезапуск сервиса, а след остаётся
  в `agent_action_log`.
- **Утренняя сводка:** workflow `DailyDirectorSummary` и Temporal Schedule
  `daily-director-summary`, созданный **на паузе**. Включается `make schedule-resume`,
  разовый прогон — `make daily-summary`. Расписание, запускающее агентный цикл
  само, тратило бы токены без запроса.
- **Телеметрия:** каждый вызов LLM и каждый вызов инструмента — отдельный span
  с атрибутами `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`, `gen_ai.request.model`.
- **Проверить:** `make smoke-ai`

---

## Управление данными

### OpenMetadata

- **Что:** каталог данных: метаданные, lineage, владельцы, домены, качество.
- **Зачем:** на вопрос «откуда взялась эта цифра» должен отвечать инструмент,
  а не человек. Lineage строится от таблицы в Citus до витрины и Cube.
- **Где:** конфиги ingestion — `governance/openmetadata/ingestion/*.yaml`,
  структура каталога — `governance/openmetadata/catalog.yaml`, правила
  назначения доменов — `assignments.yaml`.
- **Ingestion** (порядок обязателен, задан номерами файлов): PostgreSQL,
  ClickHouse, Trino/Iceberg, Kafka + Schema Registry, dbt (manifest +
  catalog → lineage), MLflow, Dagster. dbt идёт после источников БД:
  его артефакты привязываются к уже существующим в каталоге таблицам,
  и при обратном порядке граф остаётся пустым без единой ошибки в логе.
- **Домены** `commerce`, `logistics`, `finance` совпадают с зонами
  ответственности ИИ-директоров. Это не совпадение: если домен данных
  и ответственность человека расходятся, вопрос «кто отвечает за эту
  цифру» остаётся без ответа.
- **Домены создаются ДО сбора метаданных.** Каталог, где у каждой
  таблицы нет владельца, — это список таблиц; назначать владельца
  тысяче таблиц руками потом никто не станет.
- **Аутентификация** через Keycloak (`custom-oidc`), как и везде
  в окружении. Отдельного пароля у каталога нет. Токены ботов
  подписываются RSA-парой, которая **генерируется при первом старте**
  (`openmetadata-keys`), а не берётся из образа: ключи в образе взяты
  из публичного репозитория проекта и известны всем.
- **PIPELINE_SERVICE_CLIENT_ENABLED=false:** OpenMetadata по умолчанию
  ждёт Airflow, а оркестратор здесь — Dagster. С включённым клиентом
  интерфейс показывал бы кнопку «Deploy», которая всегда падает.
- **Проверить:**
  ```bash
  make up-governance
  make seed && make dbt-build      # иначе каталог соберёт пустую схему
  make ingest-metadata             # INGEST_SOURCES="dbt trino" — точечно
  make smoke-governance
  ```
  Затем http://localhost:8585 → Lineage у `marts.fct_sales_daily`.
- **ADR:** [0002-openmetadata-vs-datahub.md](adr/0002-openmetadata-vs-datahub.md)

### Контракты данных (ODCS)

- **Что:** YAML в формате Open Data Contract Standard: владелец, схема, SLA свежести,
  проверки качества.
- **Зачем:** контракт — это то, на что можно сослаться при разборе инцидента.
  И его можно проверять автоматически.
- **Где:** `governance/contracts/` — четыре контракта (`orders`, `stock`,
  витрина продаж в ClickHouse, история продаж в Iceberg) и отдельный файл
  `crosschecks.yaml`.
- **Зачем контракт отдельно от dbt-тестов:** dbt проверяет витрину,
  которую сам и построил. Контракт описывает обещание ИСТОЧНИКА всем,
  кто его читает — Debezium, Flink, витринам, агентам. Нарушение
  на источнике ломает всех потребителей сразу.
- **Все правила исполняемые.** `scripts/check_contracts.py` собирает
  правила `type: sql` из всех трёх мест, где их допускает ODCS
  (свойство, объект, корень контракта), и выполняет их на нужном
  сервере. Декларативных правил, которые ничем не проверяются, в
  репозитории нет: правило, которое нечем выполнить, — это комментарий,
  выглядящий как гарантия.
- **`crosschecks.yaml` — НЕ контракт ODCS**, и `kind` у него другой
  намеренно: контракт описывает обещание одного набора данных,
  а сверка сравнивает две системы. Три сверки: выручка ClickHouse
  против Iceberg (допуск 0 %), число заказов Citus против витрины
  (1 %), остатки Citus против витрины (1 %).
- **Коды выхода:** 0 — всё прошло, 1 — есть нарушение, 2 — проверить
  не удалось (сервер недоступен, битый контракт). Недоступный сервер
  даёт «не проверено», а не «успех»: иначе «всё зелёное» начинает
  означать «ничего не запускалось». Ноль выполненных правил — тоже
  код 2.
- **Проверить:**
  ```bash
  make check-contracts     # на целых данных — зелёное
  make break-data          # портит три места и говорит, кто должен заметить
  make check-contracts     # теперь код 1 с перечислением нарушений
  make restore-data        # возвращает значения из бэкапа
  ```
  Движок контрактов покрыт тестами (`scripts/tests/test_check_contracts.py`,
  17 тестов): проверяется, что правила собираются из всех уровней,
  недоступный сервер не считается успехом, а нарушение видно как
  нарушение. Они запускаются без Docker — `make test-python`.

---

## Доступ

### Keycloak

- **Что:** OIDC-провайдер: пользователи, роли, атрибуты, аудит.
- **Зачем:** одна точка истины по тому, кто что видит. Атрибуты `manager_id`
  и `region` попадают в JWT и доезжают до фильтра в SQL через Cube.
- **Где:** realm в JSON — `deploy/compose/conf/keycloak/realm-bismar.json`,
  импортируется при старте.
- **Роли:** `admin`, `ceo`, `commercial_director`, `finance_director`,
  `logistics_director`, `sales_manager`, `warehouse`, `analyst`.
- **OIDC-клиенты:** `web` (public + PKCE), `api-gateway`, `cube`, `grafana`,
  `dagster`, `openmetadata`, `argocd` (confidential).
- **Проверить:**
  ```bash
  scripts/kc-token.sh manager1 | cut -c1-40
  curl -s "$KEYCLOAK_URL_HOST/realms/bismar/.well-known/openid-configuration" | jq .issuer
  ```

---

## Наблюдаемость

### OpenTelemetry Collector

- **Что:** единая точка приёма телеметрии: трейсы, метрики, логи.
- **Зачем:** сервисы не знают, где живут Tempo и Loki — они отправляют OTLP в коллектор.
  Смена бэкенда — изменение одного конфига.
- **Где:** `observability/otel/otel-collector-config.yaml`.
- **Пайплайны:** traces → Tempo; metrics → VictoriaMetrics (remote write);
  logs → Loki. Процессоры: `batch`, `memory_limiter`, `resource`, `tail_sampling`
  (100 % ошибок, 10 % успешных).
- **Проверить:** `curl -s localhost:8888/metrics | grep otelcol_receiver_accepted`

### VictoriaMetrics + vmagent

- **Что:** TSDB, совместимая с Prometheus по API и PromQL.
- **Зачем:** на том же объёме метрик занимает в разы меньше памяти и диска, чем
  Prometheus, — это решающий аргумент для окружения на ноутбуке и для одного узла в проде.
- **Где:** `observability/vm/`, scrape-конфиг vmagent — `observability/vm/vmagent.yml`.
- **Проверить:** http://localhost:8428/vmui
- **ADR:** [0004-victoriametrics-vs-prometheus.md](adr/0004-victoriametrics-vs-prometheus.md)

### Grafana

- **Что:** визуализация.
- **Где:** provisioning источников — `observability/grafana/provisioning/datasources/`,
  дашборды — `observability/grafana/dashboards/`.
- **Дашборды:** «Сервисы» (RED: rate, errors, duration по сервисам и методам),
  «Поток» (lag Kafka, checkpoints Flink), «Бизнес» (витрины из Cube).
- **Вход:** OIDC Keycloak; маппинг ролей realm → роли Grafana.
- **Проверить:** http://localhost:3001 → Dashboards → Сервисы

### Loki

- **Что:** хранилище логов, индексируются только метки.
- **Зачем:** логи сервисов структурные (JSON) и содержат `trace_id` —
  из трейса в Tempo можно перейти в логи того же запроса одним кликом.
- **Где:** `observability/loki/loki-config.yaml`.
- **Проверить:** в Grafana → Explore → Loki → `{service_name="orders-svc"} | json`

### Tempo

- **Что:** хранилище трейсов.
- **Зачем:** в исходном стеке хранилища трейсов не было — добавлено, потому что
  главный диагностический вопрос «где именно задержка в цепочке web → gateway →
  orders → stock» без распределённого трейса не решается.
- **Где:** `observability/tempo/tempo-config.yaml`, трейсы в S3.
- **Проверить:** в Grafana → Explore → Tempo → Search → `service.name=api-gateway`

### Sentry SDK + GlitchTip

- **Что:** сбор необработанных ошибок и паник. GlitchTip — self-hosted бэкенд,
  совместимый с Sentry по протоколу.
- **Зачем:** self-hosted Sentry — это ~10 контейнеров и 8+ ГБ RAM; на ноутбуке
  это неоправданно. GlitchTip говорит тем же протоколом и переиспользует
  уже поднятые PostgreSQL и Valkey.
- **Где:** инициализация — `services/pkg/sentry/`, DSN — `SENTRY_DSN`
  (появляется после `make seed-glitchtip`; до этого SDK работает в no-op).
- **Проверить:**
  ```bash
  curl -s -X POST localhost:8010/debug/boom   # только при BISMAR_ENV=local
  ```
  затем http://localhost:8800 → Issues.
- **ADR:** [0008-glitchtip-instead-of-sentry.md](adr/0008-glitchtip-instead-of-sentry.md)

---

## Платформа

### Kubernetes (kind)

- **Что:** локальный кластер в Docker, 3 узла.
- **Зачем:** проверить, что платформенный слой (GitOps, mTLS, секреты) работает,
  не поднимая облако.
- **Где:** `infra/terraform/local/`. Узлы подключаются к docker-сети compose
  (`terraform_data.join_compose_network`), поэтому Go-сервисы в k8s работают
  с ТЕМИ ЖЕ данными. Это не экономия: подними Kafka и Citus второй раз
  внутри kind — и сравнивать поведение режимов станет бессмысленно,
  расхождение будет означать «разные данные», а не «разная конфигурация».
- **Версия Kubernetes:** v1.34.11, закреплена дайджестом образа узла.
  Не последняя v1.37.0 — запас в одну минорную версию относительно
  Istio 1.30 (VERSIONS.md, решение 15).
- **Предусловие:** поднятый профиль core. Без него `k8s-up` падает
  на понятном сообщении, а не на середине `terraform apply`.
- **Проверить:** `make k8s-up && make smoke-k8s`

### Argo CD

- **Что:** GitOps-доставка.
- **Зачем:** состояние кластера описано в git; `kubectl apply` руками не нужен.
- **Где:** корневое приложение — `deploy/k8s/argocd-root-app.yaml`,
  дочерние — `deploy/k8s/apps/`, общий Helm-чарт — `deploy/k8s/charts/go-service/`,
  значения по сервису — `deploy/k8s/values/`.
- **Граница с terraform:** terraform ставит только Argo CD, приложения
  разворачивает Argo CD. У объекта не должно быть двух владельцев, иначе
  `terraform apply` возвращал бы к состоянию из git ровно то, что Argo CD
  только что синхронизировал.
- **Корневое приложение применяется kubectl'ом из `k8s-up.sh`**, а не
  terraform'ом: `kubernetes_manifest` читает схему CRD на этапе plan,
  а CRD Argo CD появляются только после его установки — первый apply
  в чистом окружении падал бы всегда.
- **Вход через Keycloak** (клиент `argocd` в realm). Секрет клиента —
  ссылка `$oidc.keycloak.clientSecret` на ключ Secret'а, который создаёт
  VSO из Vault.
- **Проверить:** `kubectl -n argocd port-forward svc/argocd-server 8081:80`
  → все приложения `Synced / Healthy`

### Istio

- **Что:** service mesh.
- **Зачем:** mTLS между сервисами без изменений в коде + декларативный ответ
  на вопрос «кто кого может вызывать».
- **Версия 1.30.6**, а не последняя 1.31.2: чартов для 1.31 нет
  (VERSIONS.md, решение 15).
- **Где:** установка — `infra/terraform/local/istio.tf` (пять чартов
  в обязательном порядке base → istiod → cni → ztunnel → gateway);
  `PeerAuthentication` STRICT и `ServiceEntry` для компонентов compose —
  `deploy/k8s/apps/00-namespace-policy.yaml`; `AuthorizationPolicy`,
  `VirtualService` с ретраями и `DestinationRule` — в чарте `go-service`.
- **mTLS STRICT, а не PERMISSIVE.** PERMISSIVE выглядит точно так же
  в нормальной работе — и ровно поэтому бесполезен: с ним нельзя
  утверждать, что трафик шифруется, потому что plaintext тоже пройдёт.
- **Ретраи только для безопасных условий:** `connect-failure`,
  `refused-stream`, `unavailable`. `5xx` и `retriable-status-codes`
  исключены осознанно — сервер мог успеть выполнить операцию и упасть
  на ответе, и повтор создал бы второй заказ.
- **ServiceEntry для stateful-части compose** — цена решения
  «не дублировать Kafka и Citus в kind»: они не входят в меш, и без
  явного исключения STRICT распространился бы на исходящие соединения
  к ним, а каждый запрос к базе падал бы на рукопожатии TLS, которого
  там нет.
- **Проверить:** `make smoke-k8s` — отправляет plaintext-запрос из пода
  вне меша и ожидает отказ, а не 200.
- **ADR:** [0010-istio-ambient-vs-sidecar.md](adr/0010-istio-ambient-vs-sidecar.md)

### Vault

- **Что:** хранилище секретов.
- **Зачем:** в k8s-режиме в git не должно быть ни одного секрета. Проверяется
  `scripts/lint-repo.sh` и `smoke-k8s`.
- **Где:** политики и роли — `infra/terraform/local/vault.tf`,
  `VaultStaticSecret` на каждый сервис — `deploy/k8s/charts/go-service/templates/`.
- **Путь секрета:** `.env` → `scripts/vault-seed.sh` → KV v2 в Vault →
  `VaultStaticSecret` → обычный Secret → `envFrom` в поде. Ключи внутри
  секрета — это имена переменных окружения, которые читает
  `services/pkg/config`, а не выдуманные заново.
- **Права VSO — только чтение** своего пути: скомпрометированный оператор
  не должен уметь подменить секрет, только прочитать. Роль привязана
  к конкретному ServiceAccount и namespace, а не к `*`.
- **`rolloutRestartTargets`:** Go-сервисы читают окружение при старте,
  поэтому обновлённый Secret сам по себе ничего не меняет — VSO
  перезапускает Deployment.
- **Dev-режим — честная заглушка**, описанная в README: данные в памяти,
  без unseal. Прод-путь — Raft + auto-unseal через KMS.
- **Проверить:**
  ```bash
  make smoke-k8s   # блок 5: владелец Secret'а — VaultStaticSecret
  kubectl -n bismar get secret api-gateway-keycloak \
    -o jsonpath='{.metadata.ownerReferences[0].kind}'
  ```

### Terraform

- **Что:** инфраструктура как код.
- **Где:** `infra/terraform/local/` — kind + Helm-релизы платформы;
  `infra/terraform/cloud/` — скелет модулей для Yandex Cloud (Managed Kubernetes,
  Object Storage, Managed Kafka, Managed ClickHouse, Managed PostgreSQL, Lockbox).
- **Проверить:** `make lint-tf` (`fmt -check` + `validate`, без `apply`)

### GitLab CI

- **Что:** конвейер.
- **Где:** `.gitlab-ci.yml`.
- **Стадии:** `lint` (Go, Kotlin, Python, TS, `buf lint`, `buf breaking`, `dbt parse`,
  `terraform fmt/validate`, проверка контрактов) → `test` → `build` (образы) →
  `verify` (`helm template`, `docker compose config`).
