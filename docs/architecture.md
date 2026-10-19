# Архитектура BISMAR AI OS

## 1. Общая схема

```mermaid
flowchart TB
    subgraph edge["Доступ"]
        WEB["Web · Next.js"]
        KC["Keycloak · SSO, роли, атрибуты"]
    end

    subgraph svc["Сервисы · Go + ConnectRPC"]
        GW["api-gateway"]
        CAT["catalog-svc"]
        ORD["orders-svc"]
        STK["stock-svc"]
        AID["ai-directors-svc"]
        WFL["workflows · Temporal worker"]
    end

    subgraph oltp["Рабочие БД"]
        CITUS[("PostgreSQL + Citus")]
        YDB[("YDB · журнал движений")]
        VK[("Valkey · кэш")]
    end

    subgraph bus["Приём событий"]
        KAFKA{{"Kafka · KRaft"}}
        SR["Schema Registry"]
        DBZ["Kafka Connect · Debezium"]
    end

    subgraph stream["Потоковая обработка"]
        FLINK["Flink 2.2 · Kotlin"]
    end

    subgraph hot["Горячая аналитика"]
        CH[("ClickHouse")]
    end

    subgraph cold["Холодное хранилище"]
        S3[("SeaweedFS · S3")]
        ICE["Iceberg"]
        LK["Lakekeeper · REST-каталог"]
        TRINO["Trino"]
        SPARK["Spark"]
    end

    subgraph metrics["Метрики как код"]
        DBT["dbt"]
        CUBE["Cube + Cube Store"]
    end

    subgraph orch["Оркестрация"]
        DAG["Dagster · пакет"]
        TMP["Temporal · процессы"]
    end

    subgraph ai["AI / ML"]
        LLM["LiteLLM · шлюз"]
        VLLM["vLLM / stub"]
        QD[("Qdrant · база знаний")]
        MLF["MLflow"]
        FEAST["Feast"]
        FC["demand-forecast"]
    end

    subgraph gov["Управление данными"]
        OM["OpenMetadata"]
        ODCS["ODCS-контракты"]
    end

    subgraph obs["Наблюдаемость"]
        OTEL["OTel Collector"]
        VM[("VictoriaMetrics")]
        LOKI[("Loki")]
        TEMPO[("Tempo")]
        GT["GlitchTip"]
        GRAF["Grafana"]
    end

    WEB --> GW
    WEB -.->|OIDC| KC
    GW -.->|JWT| KC
    GW --> CAT & ORD & STK & AID
    CAT --> VK
    CAT --> CITUS
    ORD --> CITUS
    STK --> CITUS
    STK --> YDB
    WFL --> STK & ORD
    TMP <--> WFL
    GW -->|signal| TMP

    CITUS -->|outbox + CDC| DBZ --> KAFKA
    KAFKA <--> SR
    KAFKA --> FLINK
    KAFKA -.->|Kafka engine · стартовый режим| CH
    FLINK --> CH
    FLINK --> ICE
    ICE --- S3
    ICE --- LK
    TRINO --> ICE
    SPARK --> ICE
    FLINK -.->|checkpoints| S3

    CH --> DBT
    TRINO --> DBT
    DBT --> CUBE
    CUBE --> WEB & GRAF & AID
    CUBE -.->|JWT RLS| KC

    DAG --> DBT & SPARK & FEAST
    AID --> LLM --> VLLM
    AID --> QD
    AID --> FC
    AID -->|propose_action| TMP
    FC --> FEAST --> VK
    FC --> MLF
    MLF --- S3

    OM -.->|ingestion| CITUS & CH & TRINO & KAFKA & DBT & DAG & MLF
    ODCS --- OM

    svc -.->|OTLP| OTEL
    FLINK -.->|OTLP| OTEL
    OTEL --> VM & LOKI & TEMPO
    svc -.->|Sentry SDK| GT
    VM & LOKI & TEMPO --> GRAF
    GRAF -.->|OIDC| KC
```

## 2. Поток данных: от заказа до метрики

Один заказ проходит весь путь. Это и есть содержание `make smoke-all`.

```
1. Web (Next.js)
   пользователь manager1 входит через Keycloak (OIDC Authorization Code + PKCE),
   получает JWT с ролью sales_manager и атрибутами manager_id=MGR-001, region=ЦФО

2. api-gateway  (ConnectRPC, HTTP/JSON и gRPC на одном порту)
   проверяет подпись JWT по JWKS Keycloak, валидирует aud/iss/exp,
   кладёт роли и атрибуты в context и пробрасывает их дальше
   как gRPC-метаданные (x-bismar-subject, x-bismar-roles, x-bismar-manager-id, x-bismar-region)

3. orders-svc  (Citus)
   в ОДНОЙ транзакции:
     INSERT INTO orders        -- распределена по customer_id
     INSERT INTO order_items   -- распределена по customer_id (co-located)
     INSERT INTO orders_outbox -- ЛОКАЛЬНАЯ таблица на координаторе
   Payload в outbox — сериализованное Protobuf-сообщение bismar.events.v1.OrderCreated.
   Если сервис упадёт после commit, но до публикации — событие не потеряется:
   его прочитает Debezium из WAL. Это transactional outbox в чистом виде.

4. Debezium  (Kafka Connect, Postgres connector, logical replication)
   ├── таблица orders_outbox → Outbox Event Router (SMT) → топик  bismar.orders.events
   │   ключ = aggregate_id, значение = Protobuf, схема в Schema Registry (BACKWARD)
   └── таблицы orders / order_items / products / customers / stock
       → топики cdc.public.<table>, значение Avro (схемы тоже в Schema Registry)

5a. Горячий путь, вариант «стартовый режим» (CLICKHOUSE_INGEST_MODE=kafka_engine)
    ClickHouse Kafka engine читает bismar.orders.events напрямую,
    materialized view раскладывает в raw.orders_events → marts

5b. Горячий путь, вариант «stream» (профиль stream)
    Flink-джобы на Kotlin:
      sales-aggregates   — окна 1 мин и 1 час по категориям и регионам → ClickHouse
      order-enrichment   — joins с CDC-топиками клиентов и товаров → топик orders.enriched
      stock-anomalies    — падение остатка, отрицательный остаток, «закончится через N дней»
                           → топик alerts.stock → ClickHouse
    exactly-once: checkpoints в S3 + транзакционный Kafka sink + ReplacingMergeTree

6. Холодный путь  (профиль lake)
    Flink Dynamic Iceberg Sink пишет ВСЕ топики cdc.* в таблицы bronze.* в Iceberg.
    Новый CDC-топик подхватывается без изменения и перезапуска джобы.
    Каталог — Lakekeeper (REST), метаданные в Postgres, warehouse в SeaweedFS S3.

7. dbt
    target clickhouse: staging → marts (продажи по дням/категориям/регионам,
                       текущие остатки, выполнение плана); contract: enforced на витринах
    target trino:      silver/gold по Iceberg (история, год к году, сезонность)
    Запускает Dagster (dagster-dbt), по расписанию и по сенсорам.

8. Cube
    единый слой метрик поверх ClickHouse (оперативные) и Trino (исторические).
    Row-level security из того же JWT Keycloak:
      sales_manager      → WHERE manager_id = {securityContext.manager_id}
      *_director, ceo    → WHERE region = {securityContext.region}  (или без фильтра для ceo)
    pre-aggregations материализуются в Cube Store.

9. Потребители метрик — ровно одни и те же цифры:
    Web (сводка по роли) · Grafana (бизнес-дашборды) · AI-директора (инструмент query_metrics)

10. Temporal, параллельно шагам 3-9
    workflow OrderFulfillment:
      ReserveStock (activity → stock-svc, retry + таймаут)
      → если сумма > ORDER_APPROVAL_THRESHOLD: ожидание сигнала approve
        от пользователя с ролью commercial_director (web, кнопка «Одобрить»)
      → ConfirmOrder (activity → orders-svc, пишет в outbox событие OrderConfirmed)

11. AI-директор
    агентный цикл через LiteLLM (OpenAI-совместимый API):
      query_metrics    → Cube API с security context служебной учётки директора
      search_knowledge → Qdrant, ответ со ссылкой на документ из docs/knowledge/
      forecast_demand  → ml/demand_forecast (признаки из Feast online store в Valkey)
      propose_action   → создаёт Temporal workflow, который ЖДЁТ одобрения человека
    Агент никогда не выполняет изменяющее действие сам.

12. Наблюдаемость
    Один trace_id проходит web → api-gateway → orders-svc → stock-svc → Temporal activity,
    виден в Tempo. Логи сервисов — в Loki с тем же trace_id. Метрики RED — в VictoriaMetrics.
    Ошибки — в GlitchTip (Sentry SDK). Каждый вызов LLM и инструмента — отдельный span
    с атрибутами токенов и задержки.

13. OpenMetadata
    lineage: citus.public.orders → bismar.orders.events → raw.orders_events
             → marts.fct_sales → Cube.
    Контракты ODCS сверяются с фактическими схемами (dbt manifest + Schema Registry)
    скриптом в CI; качество — dbt tests + Data Quality в OpenMetadata.
```

## 3. Два пути после Kafka: почему оба

| | Горячий путь | Холодный путь |
|---|---|---|
| Назначение | табло, алерты, операционные метрики | вся история, тяжёлые расчёты, ML |
| Хранилище | ClickHouse | Iceberg в S3 |
| Задержка | секунды | минуты / часы |
| Обработка | Flink (окна, аномалии) | Trino, Spark |
| Глубина | 90 дней (TTL) | неограниченно |
| Витрины | `marts.*` через dbt-clickhouse | `gold.*` через dbt-trino |
| Кто читает | Cube → web, Grafana, алерты | Cube → BI, Feast, demand_forecast |

Iceberg — единственный источник истины по истории. ClickHouse можно пересобрать
из Iceberg (Spark-джоба `backfill`); обратное неверно.

## 4. Границы ответственности и инварианты

1. **Сервис не пишет в Kafka напрямую.** Только `INSERT` в outbox в той же транзакции,
   что и бизнес-данные. Публикует Debezium. Это убирает класс ошибок «записали в БД,
   не отправили в Kafka» и «отправили в Kafka, не записали в БД».
2. **Бизнес-события — Protobuf, CDC — Avro.** Бизнес-события это контракт между
   командами, им нужна строгая схема и кодогенерация (buf). CDC-события генерирует
   Debezium, у которого Avro-конвертер — родной путь. См.
   [ADR-0011](adr/0011-protobuf-events-avro-cdc.md).
3. **Один слой метрик.** Ни web, ни Grafana, ни AI-директор не считают выручку сами.
   Все идут в Cube. Если цифры расходятся — это баг, и `smoke-core` его ловит,
   сверяя Cube с прямым SQL.
4. **Безопасность доезжает до данных.** Роль и атрибуты из JWT Keycloak проходят через
   api-gateway → gRPC-метаданные → security context Cube → фильтр в SQL.
   У AI-директора своя сервисная учётка с ограниченными правами — агент физически
   не может увидеть больше, чем его роль.
5. **Агент предлагает, человек решает.** Изменяющие действия агента — только через
   `propose_action`, который создаёт Temporal workflow в состоянии ожидания сигнала.
6. **Контракт данных ломается в CI, а не в проде.** `scripts/check-contracts.py`
   сверяет ODCS-контракты с dbt manifest и Schema Registry.

## 5. Два режима развёртывания

| | compose | kubernetes (kind) |
|---|---|---|
| Назначение | разработка, демо, smoke-тесты | проверка платформенного слоя |
| Секреты | `.env` | только Vault (VSO) |
| Сервисы | контейнеры compose | Argo CD app-of-apps, общий Helm-чарт |
| Сеть | docker bridge | Istio, mTLS STRICT, AuthorizationPolicy |
| Stateful | в compose | **берутся из compose** (kind в той же docker-сети) |
| Прод-операторы | — | манифесты в `deploy/k8s/platform/`, локально не применяются |

Причина, по которой stateful-компоненты в k8s-режиме берутся из compose, —
ресурсы ноутбука: второй Kafka + Citus + ClickHouse в kind требуют ещё ~15 ГБ.
Прод-путь описан манифестами Strimzi / Altinity ClickHouse Operator /
Flink Kubernetes Operator / Temporal Helm и валидируется `helm template` в CI.
