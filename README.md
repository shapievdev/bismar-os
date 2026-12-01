# BISMAR AI OS

Единая платформа управления торговой компанией «Бисмар»: B2B-заказы, склад, сайт,
маркетплейсы — и AI-директора поверх общего слоя метрик.

Этот репозиторий — **монорепозиторий и локальное окружение**: он поднимает всю целевую
архитектуру и содержит сквозной демо-сценарий, который доказывает, что компоненты
действительно связаны между собой.

---

> **Итоговый отчёт по развёртыванию — [`REPORT.md`](REPORT.md).** Там прямо
> сказано, что проверено запуском, что проверено только статически и почему,
> и какие решения приняты самостоятельно.

## Дизайн интерфейса

Визуальное направление, шрифт Involve, компоненты и правила дальнейших изменений
описаны в [docs/design.md](docs/design.md). Постоянная память проекта для агентов —
[AGENTS.md](AGENTS.md).

## Что внутри

```
Go-сервисы ──gRPC(ConnectRPC)──┬── PostgreSQL + Citus
                               ├── YDB (профиль ydb)
                               └── Valkey (кэш)
         │
         └── transactional outbox ──► Debezium ──► Kafka ──┬──► Flink ──┬──► ClickHouse  (горячий путь, секунды)
                                                           │            └──► Iceberg/S3 ──► Trino / Spark  (холодный путь)
                                                           └──► Kafka engine + MV ──► ClickHouse  (стартовый режим без Flink)

ClickHouse / Trino ──► dbt ──► Cube ──┬──► Web (Next.js)
                                      ├──► Grafana
                                      └──► AI-директора (LiteLLM + Qdrant)

Dagster (пакет) · Temporal (бизнес-процессы) · OpenMetadata (lineage, контракты, качество)
Keycloak (SSO) · OpenTelemetry → VictoriaMetrics / Loki / Tempo / GlitchTip
Kubernetes (kind) · Argo CD · Terraform · Vault · Istio
```

Подробнее: [`docs/architecture.md`](docs/architecture.md),
покомпонентно: [`docs/components.md`](docs/components.md),
решения по выбору технологий: [`docs/adr/`](docs/adr/).

---

## Требования

### Посмотреть интерфейс одной командой

Из корня проекта выполните:

```bash
make start
```

Нужны **Node.js 22+ и npm**. Команда установит зависимости из lock-файла,
соберёт интерфейс и запустит его вместе с демонстрационными сервисами.
Первый запуск требует интернета. Откройте **http://localhost:3000**, нажмите
«Войти через Keycloak» и выберите роль. Пароль не нужен.
Остановка всех запущенных этой командой сервисов — **Ctrl+C** в том же терминале.
Если порт занят, команда автоматически подберёт свободный и выведет актуальный адрес.
Другие процессы не останавливаются.

Это **деморежим с искусственными данными**: Keycloak, Cube и API заменены
локальными заглушками; настоящая AI-модель, базы данных и Temporal не запускаются.
Заказы и предложения меняются только в памяти и сбрасываются после остановки.
Интерфейс работает из собранной версии, без автоматических перезагрузок.
Команда подбирает свободные порты, начиная с 3000, 4000, 8010 и 8088,
и слушает только на локальном компьютере. Используйте адрес из строки «Готово».
Секрет демо-сессии создаётся автоматически в игнорируемой папке `.cache/demo`;
существующие `.env` и `web/.env.local` не изменяются.
Для устаревших Node.js 22.0–22.12 и Node.js 23 команда автоматически скачает
Node.js 24.13.0 в `.cache/demo/runtime`, не меняя системную установку.

### Полный серверный стек

| | Минимум | Комфортно |
|---|---|---|
| Docker | Docker Engine 27+ / Docker Desktop 4.40+, compose v2 | то же |
| RAM, выделенная Docker | **16 ГБ** (профиль `core`) | 32 ГБ (`up-all`) |
| Свободный диск | 60 ГБ | 120 ГБ |
| CPU | 4 ядра | 8 ядер |
| ОС | Linux x86_64, macOS arm64 | — |

Для `make lint`/`make test` вне контейнеров понадобятся: Go 1.26, Node 24, JDK 21,
Python 3.12, `buf`, `terraform`, `kind`, `kubectl`, `helm`. Все они **не обязательны** —
соответствующие цели используют официальные образы, если локального бинарника нет.

> **Профиль `gpu`** требует NVIDIA GPU на 16–24 ГБ и NVIDIA Container Toolkit.
> Без GPU платформа полностью работоспособна: см. «Честные заглушки».

---

## Быстрый старт

```bash
cp .env.example .env
make up-core       # ~8-12 минут на первом запуске (сборка образов + импорт realm)
make seed          # 1000 товаров, 200 клиентов, 10 менеджеров, 3 склада, 2 года заказов
make smoke-core    # сквозная проверка этапа 1
```

Дальше — по этапам:

```bash
make up-stream && make smoke-stream          # Flink: агрегаты и аномалии
make up-lake   && make smoke-lake            # Iceberg + Trino + Spark + Dagster
make up-ai     && make smoke-ai              # AI-директора (режим заглушки)
make up-ydb    && make smoke-ydb              # журнал движений на YDB
make up-mpp    && make smoke-mpp              # Cloudberry (нужна сборка ~1 ч)
make up-governance && make smoke-governance  # OpenMetadata, контракты, качество
make k8s-up    && make smoke-k8s             # kind + Argo CD + Istio + Vault
make smoke-all                               # сквозной сценарий из ТЗ целиком
```

Прогноз спроса требует gold-слоя, поэтому идёт после `lake`:

```bash
make dbt-build          # собрать витрины, включая gold.gld_*_features_daily
make feast-materialize  # перенести признаки в online store (Valkey)
make train-forecast     # обучить модель и зарегистрировать её в MLflow
```

Каталог данных наполняется отдельной командой — до наполнения данных
в него приедет пустая схема без строк и без lineage:

```bash
make up-governance
make ingest-metadata    # после make seed и make dbt-build
make check-contracts    # контракты ODCS и сверки между хранилищами
```

Проверить, что проверки работают (а не просто всегда зелёные):

```bash
make break-data         # портит три места и говорит, кто должен заметить
make check-contracts    # код 1 с перечислением нарушений
make restore-data       # возвращает значения из бэкапа
```

Утренняя сводка директоров создаётся как Temporal Schedule **на паузе** —
агентный цикл по таймеру тратил бы токены без запроса:

```bash
make daily-summary      # сформировать сводки прямо сейчас
make schedule-resume    # включить расписание (07:00 Europe/Moscow)
make schedule-pause     # выключить
```

Режим Kubernetes поднимается **поверх** профиля core: узлы kind
подключаются к его docker-сети, и stateful-часть (Citus, Kafka,
ClickHouse, Keycloak, Temporal) берётся оттуда, а не поднимается
второй раз. Нужны `terraform`, `kubectl` и `kind`:

```bash
make up-core && make images   # core и образы сервисов
make k8s-up                   # kind + Istio ambient + Vault + Argo CD
make smoke-k8s                # mTLS STRICT, секреты из Vault, общие данные
make k8s-down                 # гасит только кластер, compose не трогает
```

`make help` — полный список целей.

---

## Профили compose и потребление памяти

Профили включаются накопительно: `up-stream` поднимает `core` + `stream`.

| Профиль | Что добавляет | RAM (суммарно) | Диск |
|---|---|---|---|
| `core` | Citus (2 узла), Valkey, SeaweedFS, Kafka, Schema Registry, Kafka Connect + Debezium, Kafka UI, ClickHouse, Keycloak, Temporal + UI, 5 Go-сервисов, web, Cube + Cube Store, OTel Collector, VictoriaMetrics + vmagent, Grafana, Loki, Tempo, GlitchTip — 23 постоянных контейнера | **13,5 ГБ** | ~18 ГБ |
| `stream` | Flink JobManager + TaskManager, 3 джобы | ~16 ГБ | ~22 ГБ |
| `lake` | Lakekeeper, Trino, Spark master + worker, Dagster | ~22 ГБ | ~34 ГБ |
| `ai` | LiteLLM, llm-stub, Qdrant, MLflow, demand-forecast (Feast + модель), ai-directors-svc, расписание сводок | ~16 ГБ (поверх `core`) | ~24 ГБ |
| `gpu` | vLLM (chat + embeddings) | + 20 ГБ VRAM | + 35 ГБ |
| `governance` | OpenMetadata + миграции схемы, OpenSearch, домены и контракты | ~18 ГБ (поверх `core`) | ~26 ГБ |
| `ydb` | YDB local (журнал движений остатков) | +2 ГБ к `core` | +2 ГБ |
| `mpp` | Apache Cloudberry single-node (2 сегмента) | +4 ГБ к `core` | +14 ГБ (включая сборку) |
| `up-all` | core + stream + lake + ai + governance + ydb | **~30 ГБ** | ~60 ГБ |

У каждого контейнера задан `mem_limit` — цифры выше это **сумма лимитов**, а не фактическое
потребление в покое (в покое обычно на 30–40 % меньше). Проверить фактическое:
`docker stats --no-stream`.

Сверх этого при старте профиля `core` последовательно выполняются одноразовые
контейнеры инициализации (регистрация воркера Citus, миграции goose, создание
топиков, регистрация схем и коннекторов, DDL ClickHouse, схема Temporal,
шаблон realm Keycloak) — суммарно до 2,2 ГБ, но они работают по очереди
и завершаются, поэтому пика не создают.

**На 16 ГБ RAM одновременно живут только `core`, либо `core`+`stream`.** Для `lake`,
`governance` и `ai` поднимайте профили по очереди: `make down && make up-lake`.
Данные в томах сохраняются, пересев между профилями безопасен.

---

## Порты и UI

| Компонент | URL | Логин |
|---|---|---|
| Web (Next.js) | http://localhost:3000 | через Keycloak, напр. `manager1` / `demo_local_pwd` |
| API Gateway (ConnectRPC) | http://localhost:8010 | Bearer JWT Keycloak |
| Keycloak | http://localhost:8088 | `admin` / `keycloak_local_pwd` |
| Temporal UI | http://localhost:8085 | без авторизации (локально) |
| Kafka UI | http://localhost:8086 | без авторизации (локально) |
| Schema Registry | http://localhost:8081 | — |
| Kafka Connect | http://localhost:8083 | — |
| ClickHouse HTTP | http://localhost:8123 | `bismar` / `clickhouse_local_pwd` |
| Cube API / Playground | http://localhost:4000 | JWT Keycloak |
| Grafana | http://localhost:3001 | через Keycloak (`analyst`), либо `admin` / `grafana_local_pwd` |
| VictoriaMetrics | http://localhost:8428 | — |
| Loki | http://localhost:3100 | — |
| Tempo | http://localhost:3200 | — |
| GlitchTip | http://localhost:8800 | `admin@bismar.local` / `glitchtip_local_pwd` |
| SeaweedFS S3 | http://localhost:8333 | `bismar_s3_access` / `bismar_s3_secret_local` |
| Flink UI | http://localhost:8091 | — |
| Lakekeeper | http://localhost:8181 | — |
| Trino | http://localhost:8082 | пользователь `bismar`, без пароля |
| Spark Master UI | http://localhost:8089 | — |
| Dagster | http://localhost:3002 | через Keycloak (OIDC-прокси) |
| Qdrant | http://localhost:6333/dashboard | — |
| LiteLLM | http://localhost:4001 | `sk-bismar-local-master-key` |
| llm-stub (fallback) | http://localhost:4002/docs | — |
| MLflow | http://localhost:5001 | — |
| demand-forecast | http://localhost:8300/docs | — |
| OpenMetadata | http://localhost:8585 | через Keycloak (`admin-user`) |
| OpenMetadata admin (healthcheck) | http://localhost:8586/healthcheck | — |
| OpenSearch | http://localhost:9201 | — (плагин безопасности выключен) |
| YDB UI | http://localhost:8765 | — |
| Cloudberry | `psql -h localhost -p 5435` | `gpadmin` / `cloudberry_local_pwd` |
| Citus coordinator | `psql -h localhost -p 5432` | `bismar` / `bismar_local_pwd` |
| Argo CD (k8s) | `kubectl -n argocd port-forward svc/argocd-server 8081:80` | через Keycloak |
| Istio ingress (k8s) | http://localhost:18080 | Bearer JWT Keycloak |
| Vault UI (k8s) | http://localhost:18200/ui | токен из `VAULT_DEV_ROOT_TOKEN` |

Все логины — из `.env`. В репозитории лежит только `.env.example`.

---

## Тестовые пользователи Keycloak

Realm `bismar`, пароль у всех — `KEYCLOAK_DEMO_PASSWORD` (по умолчанию `demo_local_pwd`).

| Логин | Роль | `manager_id` | `region` |
|---|---|---|---|
| `ceo` | `ceo` | — | — |
| `comdir` | `commercial_director` | — | `ЦФО` |
| `findir` | `finance_director` | — | `ЦФО` |
| `logdir` | `logistics_director` | — | `ЦФО` |
| `manager1` | `sales_manager` | `MGR-001` | `ЦФО` |
| `manager2` | `sales_manager` | `MGR-002` | `СЗФО` |
| `warehouse1` | `warehouse` | — | `ЦФО` |
| `analyst1` | `analyst` | — | — |
| `admin-user` | `admin` | — | — |

Плюс три сервисные учётки AI-директоров — `svc-commercial-director`,
`svc-finance-director`, `svc-logistics-director`. У каждой своя роль и свой
`region`, поэтому агент видит ровно то, что видит соответствующий директор,
и не больше.

Row-level security в Cube строится ровно по этим атрибутам: `sales_manager` видит
только своих клиентов, региональные роли — только свой регион. `smoke-core`
проверяет это с двух сторон: что менеджер видит только `MGR-001` и что прямой
запрос по чужому `manager_id` возвращает ноль, а не чужие цифры.

---

## Платформы: arm64 и amd64

Окружение рассчитано на Linux x86_64 и macOS arm64. Четыре компонента требуют внимания:

| Компонент | Проблема | Как решено |
|---|---|---|
| **Citus** | официального arm64-образа нет вообще; в apt-репозитории Citus на arm64 максимум версия 13.4 | образ собирается локально из `postgres:17.11-bookworm` + официальный apt Citus. По умолчанию `CITUS_VERSION=13.4` — последняя версия, доступная на обеих архитектурах. На Linux x86_64 можно поставить `CITUS_VERSION=14.2` и выполнить `make rebuild-citus` |
| **Cube Store** | `cubejs/cubestore` публикуется только под amd64 | в compose задан `platform: linux/amd64`. На Apple Silicon работает через Rosetta — pre-aggregations считаются медленнее, функционально всё корректно. Отключить pre-aggregations: `CUBEJS_PRE_AGGREGATIONS_SCHEMA=` и `preAggregations: {}` |
| **YDB local** | `ydbplatform/local-ydb` публикуется только под amd64 | `platform: linux/amd64`. Профиль `ydb` на Apple Silicon поднимается, но бенчмарк записи честно сравнивает «эмулированный YDB vs нативный Postgres» — цифры несопоставимы, об этом предупреждает сам скрипт |
| **Apache Cloudberry** | готового образа сервера нет ни под одну архитектуру (на Docker Hub только `cbdb-build-*` — окружения для сборки) | `make up-mpp` сначала вызывает `scripts/cloudberry-build.sh`, который собирает Cloudberry 2.1.0-incubating из исходников в официальном build-образе. Сборка ~40–60 минут и ~12 ГБ диска, поэтому профиль `mpp` опциональный |

Всё остальное — multi-arch.

---

## Честные заглушки

Правило: если компонент нельзя запустить локально, у него есть **рабочий** fallback,
и он описан здесь, а не замаскирован.

| Компонент | Когда не работает | Fallback |
|---|---|---|
| **vLLM** | нет NVIDIA GPU (профиль `gpu` не поднят) | LiteLLM маршрутизирует алиасы `bismar-chat` и `bismar-embed` на `llm-stub` — локальный OpenAI-совместимый сервис (`ml/llm_stub`). Он **детерминированный**: отвечает по шаблонам, корректно выполняет tool calling (возвращает валидные `tool_calls` по схеме инструментов) и считает эмбеддинги по-настоящему, на CPU, через `sentence-transformers` + `intfloat/multilingual-e5-small`. То есть агентный цикл, поиск по базе знаний и Qdrant работают честно — «придуманные» в заглушке только формулировки текста ответа. Переключение на реальную модель: `LLM_BACKEND_MODE=openai` + `OPENAI_API_KEY`, либо `make up-gpu` |
| **Прогноз спроса на другом горизонте** | модель обучена на фиксированный горизонт (`FORECAST_HORIZON_DAYS=14`) | запрос на другой горизонт пересчитывается **линейно** из дневной скорости, и ответ `/predict` содержит поле `note` с прямым предупреждением: сезонность в таком пересчёте не учтена. Выдавать результат модели, обученной на 14 дней, как прогноз на 60 без оговорки значило бы приписать ей точность, которой у неё нет |
| **Одобренное действие агента** | в демо-домене нет подсистем закупки и биллинга, которым можно отправить команду | после одобрения человеком Temporal-активность пишет строку в `agent_action_log` и переводит предложение в `EXECUTED`. Это настоящий эффект, а не имитация: таблица входит в CDC-публикацию, поэтому одобрение проходит путь Postgres → Debezium → Kafka → Iceberg так же, как любая бизнес-таблица. Чего она **не** делает — не создаёт заказ поставщику и не меняет кредитный лимит клиента |
| **RSA-ключи OpenMetadata** | в официальном образе лежит общеизвестная пара ключей из публичного репозитория проекта | пара генерируется при первом старте профиля (`openmetadata-keys`, `openssl genrsa` → DER) и живёт в именованном томе. Повторная генерация не делается: она инвалидировала бы уже выданные токены ботов. Ключ по умолчанию локально не атака, но это именно та деталь, которая переезжает в прод |
| **OpenMetadata без Airflow** | каталог по умолчанию ждёт Airflow для оркестрации ingestion, а оркестратор здесь — Dagster (ADR-0001) | `PIPELINE_SERVICE_CLIENT_ENABLED=false`, сбор метаданных запускается одноразовым контейнером (`make ingest-metadata`). С включённым клиентом интерфейс показывал бы кнопку «Deploy», которая всегда падает — это хуже, чем её отсутствие |
| **Плагин безопасности OpenSearch** | требует TLS и собственных сертификатов | выключен (`DISABLE_SECURITY_PLUGIN`). OpenSearch слушает внутреннюю docker-сеть, порт 9201 публикуется только для отладки. Прод-настройки — не в этом окружении |
| **Citus CDC** | `citus.enable_change_data_capture` на распределённых таблицах локально требует отдельного слота на каждый шард | таблица `orders_outbox` сделана **локальной** (не распределённой) на координаторе — Debezium читает её одним слотом. Это рекомендованный паттерн для outbox и он не теряет события. Распределённые `orders`/`order_items` отдаются в CDC штатным Debezium на координаторе; детали и ограничения — в [`docs/adr/0012-citus-cdc-outbox.md`](docs/adr/0012-citus-cdc-outbox.md) |
| **Flink → ClickHouse** | официального JDBC-коннектора для Flink 2.x нет | собственный sink на Flink Sink V2 + `clickhouse-jdbc` 0.10.0 в `flink-jobs/`. Это рабочий код, а не заглушка: батчи, retry, идемпотентность через `ReplacingMergeTree` |
| **Dagster + Keycloak** | у Dagster OSS нет нативного OIDC | перед Dagster стоит `oauth2-proxy`, который проверяет OIDC Keycloak и пробрасывает заголовки. Сам Dagster слушает только внутреннюю сеть |
| **Kafka: 1 брокер** | на ноутбуке 3 брокера не нужны | один брокер в KRaft-режиме, но все топики создаются скриптом `scripts/kafka-topics.sh`, который берёт `KAFKA_REPLICATION_FACTOR`/`KAFKA_MIN_INSYNC_REPLICAS` из `.env`. Прод-значения (3/2) лежат в `deploy/k8s/platform/strimzi/` |
| **Vault в dev-режиме** | Vault без dev-режима требует распечатывания (unseal) пятью ключами Шамира после каждого перезапуска | в локальном k8s-режиме Vault поднимается с `server.dev.enabled=true`: хранит данные в памяти и не требует unseal. Секреты в него заливает `scripts/vault-seed.sh` из `.env`, а Vault Secrets Operator доставляет их в поды — путь «секрет только из Vault» (правило 5 ТЗ) работает целиком, но хранилище не переживает перезапуск пода. Прод-путь — Raft + auto-unseal через KMS |
| **Argo CD без удалённого git** | Argo CD читает манифесты из git-репозитория, а не с диска хоста | если у репозитория нет `remote origin`, `make k8s-up` поднимает кластер, Istio, Vault и Argo CD, **пропускает приложения** и говорит об этом прямо, предлагая два варианта: закоммитить тег образа в `deploy/k8s/values/` (это и есть GitOps) или поставить чарты напрямую через `helm install`. Молчаливый GitOps из рабочей копии был бы хуже: он не отслеживает коммиты, а выглядел бы работающим |
| **Istio 1.30.6 вместо 1.31.2** | Helm-чартов для ветки 1.31 нет в официальном репозитории (проверено 20.10.2026, все пять чартов отдают 404) | взята последняя версия с опубликованными чартами. Подробности и таблица проверки — VERSIONS.md, решение 15 |
| **Stateful-компоненты в k8s-режиме** | поднимать Kafka/Citus/ClickHouse второй раз в kind на ноутбуке нереально | kind-кластер подключается к docker-сети compose, Go-сервисы в k8s обращаются к тем же stateful-компонентам из compose. Прод-манифесты (Strimzi, Altinity, Citus) лежат в `deploy/k8s/platform/` и локально не применяются |

---

## Структура репозитория

| Путь | Что там |
|---|---|
| `proto/` | Схемы gRPC-сервисов и бизнес-событий, `buf.yaml`, `buf.gen.yaml` |
| `services/` | Go: `pkg/` (общий код), `api-gateway`, `catalog-svc`, `orders-svc`, `stock-svc`, `workflows` (Temporal), `ai-directors-svc`, `loadgen` |
| `web/` | Next.js: вход через Keycloak, сводка из Cube, заказы, чат с AI-директором |
| `flink-jobs/` | Kotlin + Gradle Kotlin DSL, shadow jar: `sales-aggregates`, `order-enrichment`, `stock-anomalies` |
| `ml/` | `feature_repo` (Feast: entity `sku` и `customer`, offline store Trino, online store Valkey), `demand_forecast` (обучение с регистрацией в MLflow + FastAPI-сервинг), `indexer` (база знаний в Qdrant), `llm_stub` |
| `data/` | `dbt` (targets clickhouse и trino), `cube`, `clickhouse` (DDL, Kafka engine, MV), `orchestration` (Dagster) |
| `governance/` | `contracts/` — ODCS-контракты и сверки между хранилищами; `openmetadata/` — структура каталога, правила назначения доменов, конфиги ingestion |
| `observability/` | OTel Collector, Grafana provisioning и дашборды, Loki, Tempo, VictoriaMetrics |
| `deploy/compose/` | docker-compose с профилями, Dockerfile-ы, конфиги сервисов |
| `deploy/k8s/` | `charts/go-service` (один чарт на все Go-сервисы), `values/` (по сервису), `apps/` (Application'ы Argo CD, mTLS STRICT), `platform/` (прод-операторы, локально не применяются) |
| `infra/terraform/` | `local` (kind на 3 узла + Istio ambient + Vault + VSO + Argo CD), `cloud` (скелет Yandex Cloud: сеть, Managed K8s/PostgreSQL/Kafka/ClickHouse, Object Storage — только `validate`) |
| `scripts/` | `seed`, `smoke/*`, `break-data`, миграции, вспомогательные |

---

## Troubleshooting

**`make up-core` висит на `citus-coordinator`**
Первый запуск собирает образ Citus из исходного apt-репозитория — это 3–5 минут.
Смотрите `SVC=citus-coordinator make logs`. Если видите `no such package postgresql-17-citus-14.2`,
значит выставлен `CITUS_VERSION=14.2` на arm64 — верните `13.4`.

**Debezium не публикует события**
Проверьте слот репликации и статус коннектора:
```bash
psql "postgres://bismar:bismar_local_pwd@localhost:5432/bismar" -c "select * from pg_replication_slots;"
curl -s localhost:8083/connectors/bismar-outbox/status | jq
```
Частая причина — `wal_level` не `logical`: `make clean && make up-core` (том пересоздастся).

**В ClickHouse не появляются строки**
Если `CLICKHOUSE_INGEST_MODE=kafka_engine`, смотрите ошибки Kafka engine:
```bash
clickhouse-client -q "select * from system.kafka_consumers format Vertical"
```
Если профиль `stream` поднят, но режим остался `kafka_engine`, строки пишут **оба** пути.
Переключите на `flink` и перезапустите ClickHouse-инициализацию: `make down && CLICKHOUSE_INGEST_MODE=flink make up-stream`.

**Cube отдаёт 401**
Токен Cube — это JWT Keycloak. Проверьте, что у Cube правильный JWKS-URL
(`CUBEJS_JWK_URL`) и что `aud` токена — `cube`. Отладка: http://localhost:4000 → Security Context.

**Keycloak: `invalid_grant` в web**
`NEXTAUTH_URL` и redirect-URI клиента `web` должны совпадать с адресом, по которому
вы открываете браузер. При доступе не с `localhost` поправьте оба значения.

**Flink-джоба падает с `ClassNotFoundException: io.confluent...`**
`kafka-protobuf-serializer` лежит не на Maven Central, а в репозитории Confluent.
В `flink-jobs/build.gradle.kts` он подключён через `maven("https://packages.confluent.io/maven/")`.
Если собираете за прокси без доступа туда — sbt-кеш не поможет, нужен доступ к этому хосту.

**Нехватка памяти, контейнеры убиваются OOM**
Смотрите `docker stats`. На 16 ГБ держите только `core` (+`stream`). Остальные профили —
по очереди через `make down`.

**macOS: порт 5000 занят**
MLflow слушает 5001 именно поэтому (AirPlay Receiver занимает 5000).

---

## Лицензии и предостережения

- Образы и Helm-чарты **Bitnami не используются** — бесплатный каталог урезан с 2025 года.
- **MinIO не используется** — community edition не развивается; S3-хранилище — SeaweedFS.
- Apache Cloudberry — проект в инкубаторе Apache; для прода в РФ рассматривается
  Arenadata DB с коммерческой поддержкой, см. [`docs/adr/0009-cloudberry-vs-arenadata.md`](docs/adr/0009-cloudberry-vs-arenadata.md).
