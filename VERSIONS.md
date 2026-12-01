# Версии компонентов BISMAR AI OS

Все версии проверены по официальным источникам **19.10.2026**.
Тег `latest` не используется ни в одном месте репозитория (проверяется в CI — `make lint`).

Источники: GitHub Releases / Tags (`api.github.com`), Docker Hub Registry API (`hub.docker.com/v2`),
quay.io API, Maven Central (`repo1.maven.org`), Confluent Maven (`packages.confluent.io`), PyPI JSON API,
`nodejs.org/dist/index.json`, apt-репозиторий Citus (`repos.citusdata.com`).

Колонка «arm64» относится к `linux/arm64` (Apple Silicon). `amd64 only` означает запуск под эмуляцией
или локальную сборку — подробности в README, раздел «Платформы».

## Языки и тулчейн

| Компонент | Версия | Образ / источник | arm64 | Проверено |
|---|---|---|---|---|
| Go | 1.26.2 | `golang:1.26.2-alpine` | ✅ | 2026-10-19 |
| Node.js | 24.22.0 (LTS Krypton) | `node:24.22.0-alpine` | ✅ | 2026-10-19 |
| Node.js (локальный fallback для `make start`) | 24.13.0 | [npm](https://www.npmjs.com/package/node/v/24.13.0), `npm view node@24.13.0 version` | ✅ | 2026-11-24 |
| Python | 3.12 | `python:3.12-slim-bookworm` | ✅ | 2026-10-19 |
| JDK | 21 (сборка), байткод под 17 | `gradle:9.8.1-jdk21-noble` | ✅ | 2026-10-19 |
| Gradle | 9.8.1 | `gradle:9.8.1-jdk21-noble` | ✅ | 2026-10-19 |
| Kotlin | 2.4.21 | Gradle plugin | — | 2026-10-19 |
| buf | 1.74.0 | `bufbuild/buf` | ✅ | 2026-10-19 |
| goose | 3.29.0 | Go module | ✅ | 2026-10-19 |
| Next.js | 16.4.6 | [GitHub release](https://github.com/vercel/next.js/releases/tag/v16.4.6), npm | ✅ | 2026-11-24 |
| React | 19.3.1 | npm | ✅ | 2026-10-19 |
| TypeScript | **6.0.3** | npm | ✅ | 2026-10-19 |
| ESLint | 10.13.0 | npm | ✅ | 2026-10-19 |
| typescript-eslint | 8.72.0 | npm | ✅ | 2026-10-19 |
| Vitest | 5.0.5 | npm | ✅ | 2026-10-19 |
| Auth.js (next-auth) | 5.0.0-beta.32 | npm | ✅ | 2026-10-19 |
| @connectrpc/connect | 2.2.0 | npm | ✅ | 2026-10-19 |
| @bufbuild/protobuf | 2.16.0 | npm | ✅ | 2026-10-19 |
| @sentry/nextjs | 11.8.0 | npm | ✅ | 2026-10-19 |

## Профиль `core`

| Компонент | Версия | Образ | arm64 | Проверено |
|---|---|---|---|---|
| PostgreSQL | 17.11 | `postgres:17.11-bookworm` (база для своего образа) | ✅ | 2026-10-19 |
| Citus | 13.4.0 | собирается локально, см. ниже | ✅ | 2026-10-19 |
| Valkey | 9.1.2 | `valkey/valkey:9.1.2-alpine` | ✅ | 2026-10-19 |
| SeaweedFS | 4.48 | `chrislusf/seaweedfs:4.48` | ✅ | 2026-10-19 |
| Apache Kafka | 4.3.1 (KRaft) | `apache/kafka:4.3.1` | ✅ | 2026-10-19 |
| Confluent Schema Registry | 8.3.2 | `confluentinc/cp-schema-registry:8.3.2` | ✅ | 2026-10-19 |
| Debezium Connect | 3.7.0.Final | `quay.io/debezium/connect:3.7.0.Final` | ✅ | 2026-10-19 |
| Kafka UI (kafbat) | 1.3.0 | `kafbat/kafka-ui:v1.3.0` | ✅ | 2026-10-19 |
| ClickHouse | 26.8.31.2 (LTS) | `clickhouse/clickhouse-server:26.8.31.2-alpine` | ✅ | 2026-10-19 |
| Keycloak | 26.8.1 | `quay.io/keycloak/keycloak:26.8.1` | ✅ | 2026-10-19 |
| Temporal Server | 1.32.1 | `temporalio/server:1.32.1` | ✅ | 2026-10-19 |
| Temporal admin-tools | 1.32.1 | `temporalio/admin-tools:1.32.1` | ✅ | 2026-10-19 |
| Temporal UI | 2.56.0 | `temporalio/ui:2.56.0` | ✅ | 2026-10-19 |
| Cube | 1.8.8 | `cubejs/cube:v1.8.8` | ✅ | 2026-10-19 |
| Cube Store | 1.8.8 | `cubejs/cubestore:v1.8.8` | ❌ amd64 only | 2026-10-19 |
| dbt-core | 1.12.6 | свой образ | ✅ | 2026-10-19 |
| dbt-adapters | 1.24.x (pin `<1.25`) | — | ✅ | 2026-10-19 |
| dbt-clickhouse | 1.10.3 | — | ✅ | 2026-10-19 |

## Наблюдаемость

| Компонент | Версия | Образ | arm64 | Проверено |
|---|---|---|---|---|
| OpenTelemetry Collector (contrib) | 0.163.1 | `otel/opentelemetry-collector-contrib:0.163.1` | ✅ | 2026-10-19 |
| VictoriaMetrics | 1.154.0 | `victoriametrics/victoria-metrics:v1.154.0` | ✅ | 2026-10-19 |
| vmagent | 1.154.0 | `victoriametrics/vmagent:v1.154.0` | ✅ | 2026-10-19 |
| Grafana | 13.2.4 | `grafana/grafana:13.2.4` | ✅ | 2026-10-19 |
| Loki | 3.7.8 | `grafana/loki:3.7.8` | ✅ | 2026-10-19 |
| Tempo | 3.1.0 | `grafana/tempo:3.1.0` | ✅ | 2026-10-19 |
| GlitchTip | 6.2.6 | `glitchtip/glitchtip:6.2.6` | ✅ | 2026-10-19 |

## Профиль `stream`

| Компонент | Версия | Источник | arm64 | Проверено |
|---|---|---|---|---|
| Apache Flink | **2.2.1** | `apache/flink:2.2.1-java17` | ✅ | 2026-10-19 |
| flink-connector-kafka | 5.0.0-2.2 | Maven Central | — | 2026-10-19 |
| flink-avro-confluent-registry | 2.2.1 | Maven Central | — | 2026-10-19 |
| iceberg-flink-runtime-2.2 | 1.12.0 | Maven Central | — | 2026-10-19 |
| kafka-protobuf-serializer | 8.3.2 | packages.confluent.io | — | 2026-10-19 |
| clickhouse-jdbc / client-v2 | 0.10.0 | Maven Central | — | 2026-10-19 |
| kafka-avro-serializer | 8.3.2 | packages.confluent.io | — | 2026-10-19 |
| hadoop-common | 3.4.2 | Maven Central | — | 2026-10-19 |
| Kotlin shadow plugin | 9.6.1 | Gradle Plugin Portal | — | 2026-10-19 |
| ktlint-gradle | 14.2.0 (ktlint 1.8.0) | Gradle Plugin Portal | — | 2026-10-19 |
| JUnit BOM | 6.1.3 | Maven Central | — | 2026-10-19 |
| AssertJ | 3.27.7 | Maven Central | — | 2026-10-19 |

## Профиль `lake`

| Компонент | Версия | Образ / артефакт | arm64 | Проверено |
|---|---|---|---|---|
| Apache Iceberg | 1.12.0 | Maven Central | — | 2026-10-19 |
| Lakekeeper | 0.14.1 | `quay.io/lakekeeper/catalog:v0.14.1` | ✅ | 2026-10-19 |
| Trino | 484 | `trinodb/trino:484` | ✅ | 2026-10-19 |
| Apache Spark | **4.1.3** | `apache/spark:4.1.3-scala2.13-java17-python3-ubuntu` | ✅ | 2026-10-19 |
| iceberg-spark-runtime-4.1_2.13 | 1.12.0 | Maven Central | — | 2026-10-19 |
| Dagster | 1.13.26 | свой образ | ✅ | 2026-10-19 |
| dagster-dbt | 0.29.26 | PyPI | ✅ | 2026-10-19 |
| dbt-trino | 1.10.6 | PyPI | ✅ | 2026-10-19 |

## Профили `ydb` и `mpp`

| Компонент | Версия | Образ | arm64 | Проверено |
|---|---|---|---|---|
| YDB (local) | 26.3.1.19 | `ydbplatform/local-ydb:26.3.1.19` | ❌ amd64 only | 2026-10-19 |
| ydb-go-sdk | 3.x | Go module | ✅ | 2026-10-19 |
| Apache Cloudberry (incubating) | 2.1.0-incubating | сборка из исходников | ⚠️ только сборка | 2026-10-19 |

## Профили `ai` и `gpu`

| Компонент | Версия | Образ | arm64 | Проверено |
|---|---|---|---|---|
| LiteLLM proxy | 1.106.0 | `litellm/litellm:v1.106.0` | ✅ | 2026-10-19 |
| Qdrant | 1.19.2 | `qdrant/qdrant:v1.19.2` | ✅ | 2026-10-19 |
| MLflow | 3.17.1 | `ghcr.io/mlflow/mlflow:v3.17.1` | ✅ | 2026-10-19 |
| Feast | 0.67.0 | свой образ | ✅ | 2026-10-19 |
| vLLM | 0.32.0 | `vllm/vllm-openai:v0.32.0` | ✅ (нужен NVIDIA GPU) | 2026-10-19 |
| sentence-transformers | 6.1.0 | PyPI (CPU-fallback эмбеддингов) | ✅ | 2026-10-19 |
| FastAPI | 0.149.0 | PyPI | ✅ | 2026-10-19 |

## Профиль `governance`

| Компонент | Версия | Образ | arm64 | Проверено |
|---|---|---|---|---|
| OpenMetadata server | 2.0.5 | `openmetadata/server:2.0.5` | ✅ | 2026-10-19 |
| OpenMetadata ingestion | 2.0.5 | `openmetadata/ingestion:2.0.5` | ✅ | 2026-10-19 |
| OpenSearch | 2.19.6 | `opensearchproject/opensearch:2.19.6` | ✅ | 2026-10-19 |

## Платформа (k8s-режим)

| Компонент | Версия | Источник | arm64 | Проверено |
|---|---|---|---|---|
| kind | 0.33.0 | GitHub Releases | ✅ | 2026-10-19 |
| kind node image | v1.35.0 | `kindest/node:v1.35.0` | ✅ | 2026-10-19 |
| Terraform | 1.16.6 | GitHub Releases | ✅ | 2026-10-19 |
| Argo CD | 3.5.5 | Helm chart / GitHub | ✅ | 2026-10-19 |
| Istio | 1.31.2 | Helm chart / GitHub | ✅ | 2026-10-19 |
| Vault | 2.2.0 | `hashicorp/vault:2.2.0` + Helm | ✅ | 2026-10-19 |
| Vault Secrets Operator | 1.6.1 | Helm chart | ✅ | 2026-10-19 |

---

## Решения по совместимости

### 1. Flink 2.2.1, а не 2.3.0 — из-за Kafka-коннектора

Последний релиз Flink — **2.3.0**, и `iceberg-flink-runtime-2.3:1.12.0` для него уже есть.
Но внешний коннектор `org.apache.flink:flink-connector-kafka` на Maven Central опубликован
максимум как **`5.0.0-2.2`** — то есть собран под Flink 2.2. Сборки под 2.3 нет.

Последняя пара, где совместимы **и** Kafka-коннектор, **и** Iceberg-runtime:

```
Flink 2.2.1
  ├── org.apache.flink:flink-connector-kafka:5.0.0-2.2
  ├── org.apache.flink:flink-avro-confluent-registry:2.2.1
  └── org.apache.iceberg:iceberg-flink-runtime-2.2:1.12.0
```

Поэтому взят **Flink 2.2.1**. Переход на 2.3.x — после публикации `flink-connector-kafka:*-2.3`.

### 2. Нет JDBC-коннектора Flink для 2.x → свой ClickHouse-sink

`org.apache.flink:flink-connector-jdbc` опубликован максимум как **`3.4.0-1.20`** — только под Flink 1.20.
Под Flink 2.x официального JDBC-коннектора нет.

Решение: в `flink-jobs/` реализован собственный sink на Flink Sink V2 API поверх официального
клиента `com.clickhouse:clickhouse-jdbc:0.10.0` (батчи + `ReplacingMergeTree` для идемпотентности).
Это не заглушка, а рабочий код — детали в `docs/components.md`.

### 3. Spark 4.1.3, а не 4.2/4.3 — из-за Iceberg

Последний релиз Spark — 4.2.0 (и 4.3.0-rc). Iceberg 1.12.0 публикует runtime максимум как
`iceberg-spark-runtime-4.1_2.13`. Берём **Spark 4.1.3** (последний патч ветки 4.1).

### 4. Citus 13.4, а не 14.2 — из-за arm64

В apt-репозитории Citus (`repos.citusdata.com/community/debian`) на 19.10.2026:

| Арх | Доступные Citus для PG17 |
|---|---|
| amd64 | 13.0 … 14.2 |
| arm64 | **только 13.4** |

Последняя версия, доступная на **обеих** платформах, — **13.4.0** на PostgreSQL 17.
Она и стоит по умолчанию (`CITUS_VERSION=13.4` в `.env.example`), чтобы окружение было
идентичным на Linux x86_64 и macOS arm64. `citus.enable_change_data_capture` появился
в Citus 11.1, так что CDC-сценарий этапа 1 полностью рабочий.

На Linux x86_64 можно поднять 14.2: `CITUS_VERSION=14.2` в `.env` и `make rebuild-citus`.

Готового arm64-образа Citus нет вообще: `citusdata/citus:14.2.0-pg17` — `linux/amd64` only.
Поэтому образ собирается локально из `postgres:17.11-bookworm` + официальный apt-репозиторий Citus
(`deploy/compose/images/citus/Dockerfile`).

### 5. dbt: ключ совместимости — `dbt-adapters`

| Пакет | Требование |
|---|---|
| `dbt-core==1.12.6` | `dbt-adapters>=1.24.5,<2.0` |
| `dbt-clickhouse==1.10.3` | `dbt-adapters>=1.22.0,**<1.25.0**` |
| `dbt-trino==1.10.6` | `dbt-adapters>=1.16,<2.0` |

Пересечение — `dbt-adapters>=1.24.5,<1.25.0`. Поэтому в `data/dbt/requirements.txt`
`dbt-adapters` закреплён жёстко; без этого pip-резолвер подтянет 1.25+ и `dbt-clickhouse` сломается.

### 6. Debezium берётся с quay.io, не с Docker Hub

На Docker Hub образ `debezium/connect` не обновляется с 3.0.0.Final (проверено 19.10.2026).
Актуальная публикация — `quay.io/debezium/connect:3.7.0.Final`. Это официальный реестр проекта.

### 7. Temporal: `server` + `admin-tools`, а не `auto-setup`

`temporalio/auto-setup` на Docker Hub остановился на ветке 1.23 (проверено 19.10.2026).
Используется `temporalio/server:1.32.1` + одноразовый job на `temporalio/admin-tools:1.32.1`,
который накатывает схему. Это ближе к прод-развёртыванию и даёт актуальную версию.

### 8. ClickHouse — LTS-ветка

Последний stable — 26.9.22.3, последний LTS — **26.8.31.2**. Для референсного окружения взят LTS:
`dbt-clickhouse` и `clickhouse-java` тестируются против LTS, а ветка 26.8 поддерживается дольше.

### 9. TypeScript 6.0.3, а не 7.0.2 — из-за typescript-eslint

Последняя версия TypeScript — **7.0.2**. Но `typescript-eslint@8.72.0`
(последний релиз, других мажоров нет) объявляет peer-зависимость
`typescript: ">=4.8.4 <6.1.0"`. С TypeScript 7 линтер не работает.

Последняя совместимая пара: **TypeScript 6.0.3 + typescript-eslint 8.72.0**.
`eslint-config-next@16.4.2` при этом требует только `typescript >=3.3.1` и
`eslint >=9.0.0`, поэтому ESLint взят последний — 10.13.0.

Переход на TypeScript 7 — после выхода typescript-eslint с поддержкой 7.x.

### 10. Auth.js берётся из beta-канала

У `next-auth` в dist-tag `latest` лежит ветка **4.24.15**, которая не поддерживает
App Router Next.js 16. Ветка 5 (Auth.js) публикуется только в канале `beta`:
последняя — **5.0.0-beta.32**. Это единственный вариант для Next.js 16, поэтому
версия закреплена точно (`save-exact=true` в `.npmrc`), чтобы beta не поехала сама.

### 11. OpenSearch 2.19.6, а не 3.x

OpenMetadata 2.0.x официально поддерживает OpenSearch ветки 2.19. Поднимать 3.9 не стоит —
несовместимость клиента приводит к падению индексации при `metadata ingest`.

### 12. pandas 2.3.3, а не 3.0.6 — из-за Feast

Последняя версия pandas — **3.0.6**. Feast **0.67.0** (последний релиз, проверено 20.10.2026)
объявляет `pandas<3,>=1.4.3`. Прогноз спроса обучается и отдаётся из одного окружения
с Feast (`ml/requirements.txt`), поэтому версия общая.

Последняя совместимая пара: **pandas 2.3.3 + feast 0.67.0**. Остальные потребители pandas
в репозитории (обучение модели, проверка контрактов) на 2.x работают без изменений.

Экстра `feast[redis]` тянет `redis<8` — это ограничение Feast. На стороне Go используется
`go-redis/v9` и Valkey 9.1.2, здесь ограничение не действует: речь только о Python-клиенте.

Offline store — Trino (`feast[trino]` требует `trino<0.400,>=0.305`, у нас 0.340.0),
online store — Valkey по протоколу Redis.

Переход на pandas 3 — после релиза Feast с поддержкой 3.x.

### 13. Образ ingestion OpenMetadata пинуется до патча

Проверено 20.10.2026 на Docker Hub:

| Образ | Теги (хвост) | arm64 |
|---|---|---|
| `openmetadata/server` | …, `2.0.3`, `2.0.4`, **`2.0.5`** | да |
| `openmetadata/ingestion` | …, `2.0.5.0`, **`2.0.5.1`**, и плавающий `2.0.5` | да |
| `opensearchproject/opensearch` | …, `2.19.5`, **`2.19.6`**, `3.9.0` | да |

У сервера теги только трёхкомпонентные, у ingestion — четырёхкомпонентные плюс
трёхкомпонентный алиас `2.0.5`, который переезжает на последний патч (обновился
одновременно с `2.0.5.1`). Такой тег формально не `latest`, но ведёт себя так же,
поэтому `OPENMETADATA_INGESTION_VERSION=2.0.5.1` — точная версия.

`docker.getcollate.io` (адрес из официальной документации) — прокси к Docker Hub:
на `/v2/` он отдаёт `www-authenticate` с `realm="https://auth.docker.io/token"`.
Образы берутся напрямую с Docker Hub, это тот же артефакт без лишнего посредника.

OpenSearch остаётся на ветке 2.19 (решение 11): ветка 3.x для OpenMetadata 2.0.x
не поддерживается.

### 14. Python-линтер: ruff 0.17.1 и явный набор правил

Было 0.15.1, стало **0.17.1** (последняя, проверено 20.10.2026). Вместе с этим
появился `ruff.toml` в корне с явным `select`.

Причина не в версии, а в том, что набор правил по умолчанию (`E4`, `E7`, `E9`, `F`)
не включает `BLE` и `S`. Осознанные подавления вида `# noqa: BLE001` при этом
превращаются в «лишнюю директиву»: линтер начинает ругаться на комментарий,
объясняющий решение, вместо того чтобы проверять само решение. Явный список
правил делает локальный прогон и CI идентичными.

`RUF001`–`RUF003` («неоднозначные» юникод-символы) отключены: это кириллица
в комментариях и сообщениях, а по правилу 8 ТЗ документация на русском.

### 15. Istio 1.30.6, а не последняя 1.31.2 — чартов для 1.31 нет

Последний релиз Istio на GitHub — **1.31.2** (16.10.2026). Но Helm-чартов для
ветки 1.31 в официальном репозитории чартов нет. Проверено 20.10.2026 прямым
запросом к `https://istio-release.storage.googleapis.com/charts`:

| Чарт | 1.31.2 | 1.31.0 | 1.30.6 |
|---|---|---|---|
| `base` | 404 | 404 | 200 |
| `istiod` | 404 | 404 | 200 |
| `cni` | 404 | 404 | 200 |
| `ztunnel` | 404 | 404 | 200 |
| `gateway` | 404 | 404 | 200 |

Версия 1.31.0 присутствует в `index.yaml` (сгенерирован 16.10.2026), но архив
по указанному адресу не отдаётся. Последняя версия, которую можно поставить
Helm'ом — **1.30.6**.

Istio ставится пятью чартами, а не `istioctl`, осознанно: версия меша попадает
в git тем же способом, что остальные компоненты, и обновление становится diff'ом,
а не командой в терминале. Цена этого решения — зависимость от публикации чартов,
и она здесь проявилась.

Образ узла kind взят **v1.34.11**, а не последний v1.37.0: запас в одну минорную
версию Kubernetes надёжнее, чем проверка совместимости с Istio 1.30 на ходу.
Образ закреплён дайджестом — kind перевыпускает теги узловых образов
при пересборке.

### 16. Версии чартов k8s-режима

Проверено 20.10.2026 по `index.yaml` соответствующих репозиториев.

| Компонент | Чарт | Приложение | Примечание |
|---|---|---|---|
| Argo CD | **10.10.5** | v3.5.5 | версия чарта ≠ версия приложения |
| HashiCorp Vault | **0.34.1** | 2.0.4 | |
| Vault Secrets Operator | **1.6.0** | 1.6.0 | релиз 1.6.1 на GitHub есть, чарта ещё нет |
| Strimzi Kafka Operator | **1.3.0** | 1.3.0 | только прод-путь |
| Flink Kubernetes Operator | **1.16.1** | 1.16.1 | только прод-путь |
| Altinity ClickHouse Operator | **0.27.4** | 0.27.4 | только прод-путь |
| Temporal | **1.7.0** | 1.32.0 | образ переопределён на 1.32.1 — как в compose |

Отдельно про Argo CD: у `argo-helm` версия чарта и версия приложения различаются
(чарт 10.10.5 ставит Argo CD v3.5.5). Указать в `version` чарта «3.5.5» — верный
способ получить ошибку «chart version not found», поэтому переменная называется
`argocd_chart_version`, а не `argocd_version`.

Провайдеры Terraform: `helm` **~> 3.3** (в 3.0 блоки `kubernetes` и `set`
стали вложенными объектами и списками — синтаксис 2.x не работает),
`kubernetes` **~> 3.4** (в 3.0 ресурсы без суффикса `_v1` объявлены устаревшими,
поэтому везде `kubernetes_namespace_v1`), `vault` **~> 5.13**,
`tehcyx/kind` **~> 0.11**, `kreuzwerker/docker` **~> 4.6**.
