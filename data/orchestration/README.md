# Dagster: оркестрация пакетных задач

Code location — `bismar_dagster`. Загружается Dagster из
`deploy/compose/conf/dagster/workspace.yaml`.

## Почему Dagster, а не Airflow

Единица работы здесь — **витрина**, а не задача. У витрины есть схема,
контракт (ODCS), владелец и зависимости от других витрин, и вопрос, который
задают чаще всего, — «актуальна ли `fct_sales_daily` и из чего она собрана».

`dagster-dbt` превращает каждую модель dbt в ассет автоматически, и граф
зависимостей берётся из dbt manifest. Описанный руками граф (как в Airflow)
неизбежно расходится с реальностью; здесь расходиться нечему.

Полное обоснование: [ADR-0001](../../docs/adr/0001-dagster-vs-airflow.md).

## Ассеты

| Ассет | Группа | Что делает |
|---|---|---|
| `stg_*`, `dim_*`, `fct_*` | dbt (clickhouse) | оперативные витрины, 11 моделей |
| `slv_*`, `gld_*` | dbt (trino) | исторические витрины по Iceberg, 6 моделей |
| `iceberg_maintenance` | lakehouse | склейка файлов, манифестов, удаление снапшотов |
| `feast_materialize` | ml | признаки из offline store (Trino) в online (Valkey) |
| `outbox_cleanup` | platform | удаление опубликованных строк outbox |

Два набора dbt-ассетов, а не один: модели ClickHouse и Trino используют
разный SQL (`json_value` есть в Trino, но не в ClickHouse), и сборка всех
моделей на одном target падает на синтаксисе.

## Проверки ассетов

`asset_check`, а не отдельные ассеты: проверка привязана к данным и видна
рядом с ними. Проверка, живущая отдельным ассетом, со временем перестаёт
запускаться вместе с тем, что проверяет.

| Проверка | Что утверждает |
|---|---|
| `revenue_matches_source` | выручка в витрине равна сумме подтверждённых заказов |
| `no_negative_available_stock` | нет позиций с отрицательным доступным остатком |
| `monthly_matches_daily` | горячий и холодный путь считают одно и то же |
| `bronze_file_count_sane` | склейка файлов действительно сработала |

`monthly_matches_daily` — самая важная: это проверка главного
архитектурного обещания. Если ClickHouse и Iceberg расходятся больше
чем на 0,1 %, один из путей потерял или удвоил данные, и дальше им
нельзя доверять по отдельности.

## Расписания и сенсоры

| Что | Когда | Почему так |
|---|---|---|
| `hot_marts_every_15_min` | каждые 15 минут | табло и ответы AI-директоров обещают свежесть в минутах |
| `cold_marts_nightly` | 02:30 UTC | пересчёт всей истории конкурирует за CPU с оперативной нагрузкой |
| `outbox_cleanup_daily` | 04:00 UTC | очистка журнала после ночной сборки |
| `bronze_new_data_sensor` | каждые 5 минут | новый снапшот в bronze → пересборка silver/gold, не дожидаясь ночи |
| `orders_without_workflow_sensor` | каждые 10 минут | диагностика: заказы, застрявшие в NEW |

**Все расписания и сенсоры по умолчанию выключены.** Включённый по
умолчанию пересчёт витрин начинает молотить при первом запуске окружения,
до того как появились данные. Включаются в UI или так:

```bash
docker compose exec dagster dagster schedule start hot_marts_every_15_min
docker compose exec dagster dagster sensor start bronze_new_data_sensor
```

`orders_without_workflow_sensor` ничего не запускает: он только пишет
предупреждение. Перезапуск workflow — изменяющее действие, и решение
о нём принимает человек, а не сенсор.

## Вход через Keycloak

У Dagster OSS нет нативного OIDC, поэтому перед ним стоит `oauth2-proxy`.
Сам Dagster слушает только внутреннюю сеть (`expose`, а не `ports`),
наружу публикуется прокси на порту 3002. Это честная заглушка, описанная
в README.

## Проверка

```bash
make smoke-lake
```

Вручную:

```bash
# code location загрузился
docker compose exec dagster curl -s localhost:3000/server_info | jq

# материализовать горячие витрины
docker compose exec dagster dagster job execute -j hot_marts -m bismar_dagster

# материализовать холодные витрины и обслужить Iceberg
docker compose exec dagster dagster job execute -j cold_marts -m bismar_dagster

# список ассетов
docker compose exec dagster dagster asset list -m bismar_dagster
```

## Если code location не загружается

Самая частая причина — нет `data/dbt/target/manifest.json`: `dagster-dbt`
строит ассеты из него. Модуль проверяет это и даёт прямое сообщение
вместо стектрейса. Собрать manifest:

```bash
docker compose run --rm dbt parse --target clickhouse
```
