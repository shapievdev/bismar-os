"""Расписания и сенсоры.

Разделение по частоте отражает назначение слоёв, а не вкус:

  горячие витрины    каждые 15 минут — табло обещает свежесть в минутах
  холодные витрины   ночью — это вся история, и пересчитывать её
                     каждые 15 минут бессмысленно и дорого
  обслуживание       ночью после холодных витрин
  очистка outbox     раз в сутки

Сенсор дополняет расписание там, где фиксированное время не подходит:
прибытие новых данных в bronze невозможно предсказать по часам.
"""

from __future__ import annotations

import datetime as dt

from dagster import (
    AssetSelection,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    RunRequest,
    ScheduleDefinition,
    SensorEvaluationContext,
    SensorResult,
    SkipReason,
    define_asset_job,
    sensor,
)

from .resources import TrinoResource

# ---------------------------------------------------------------------------
# Задания
# ---------------------------------------------------------------------------

# Задания собраны из ЯВНЫХ наборов ассетов, а не из селекторов по тегам:
# имена тегов, которые dagster-dbt присваивает ассетам, различаются между
# минорными версиями, и задание, собранное по тегу, однажды тихо станет
# пустым. Имена моделей — это контракт, видимый в dbt_project.yml.
hot_marts_job = define_asset_job(
    name="hot_marts",
    description=(
        "Оперативные витрины ClickHouse. Каждые 15 минут: табло и ответы "
        "AI-директоров обещают свежесть в минутах."
    ),
    selection=AssetSelection.assets(
        "stg_orders",
        "stg_order_items",
        "stg_products",
        "stg_customers",
        "stg_stock",
        "stg_sales_plan",
        "dim_product",
        "dim_customer",
        "fct_sales_daily",
        "fct_stock_current",
        "fct_plan_execution",
    ),
)

cold_marts_job = define_asset_job(
    name="cold_marts",
    description=(
        "Исторические витрины по Iceberg плюс обслуживание таблиц "
        "и материализация признаков Feast. Ночью: пересчёт всей истории "
        "конкурирует за CPU с оперативной нагрузкой."
    ),
    selection=AssetSelection.assets(
        "slv_orders",
        "slv_order_items",
        "slv_products",
        "gld_sales_monthly",
        "gld_sales_yoy",
        "gld_seasonality",
        "iceberg_maintenance",
        "feast_materialize",
    ),
)

platform_job = define_asset_job(
    name="platform_maintenance",
    description="Очистка опубликованных строк outbox.",
    selection=AssetSelection.assets("outbox_cleanup"),
)


# ---------------------------------------------------------------------------
# Расписания
# ---------------------------------------------------------------------------

hot_marts_schedule = ScheduleDefinition(
    name="hot_marts_every_15_min",
    job=hot_marts_job,
    cron_schedule="*/15 * * * *",
    # Расписания выключены по умолчанию: включённый по умолчанию
    # пересчёт витрин при первом запуске окружения начинает молотить
    # до того, как появились данные.
    default_status=DefaultScheduleStatus.STOPPED,
    execution_timezone="UTC",
)

cold_marts_schedule = ScheduleDefinition(
    name="cold_marts_nightly",
    job=cold_marts_job,
    # 02:30 UTC: после полуночи по московскому времени, когда дневная
    # нагрузка закончилась.
    cron_schedule="30 2 * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    execution_timezone="UTC",
)

platform_schedule = ScheduleDefinition(
    name="outbox_cleanup_daily",
    job=platform_job,
    cron_schedule="0 4 * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    execution_timezone="UTC",
)


# ---------------------------------------------------------------------------
# Сенсор на новые данные в Iceberg
# ---------------------------------------------------------------------------


@sensor(
    name="bronze_new_data_sensor",
    job=cold_marts_job,
    minimum_interval_seconds=300,
    default_status=DefaultSensorStatus.STOPPED,
    description=(
        "Запускает пересборку холодных витрин, когда в bronze появился "
        "новый снапшот Iceberg.\n\n"
        "Зачем сенсор, если есть ночное расписание: догрузка исторических "
        "данных или подключение нового CDC-топика происходит в произвольный "
        "момент, и ждать до ночи, чтобы увидеть их в silver, незачем. "
        "Расписание остаётся как гарантия, что пересборка случится даже "
        "при молчащем потоке."
    ),
)
def bronze_new_data_sensor(
    context: SensorEvaluationContext,
    trino: TrinoResource,
) -> SensorResult | SkipReason:
    try:
        rows = trino.query_rows(
            """
            SELECT max(snapshot_id), max(committed_at)
            FROM iceberg.bronze."cdc_events$snapshots"
            """
        )
    except Exception as exc:  # noqa: BLE001
        # Таблицы может не быть, если профиль lake только поднялся
        # или Flink-джоба ещё не писала. Это не ошибка сенсора.
        return SkipReason(f"bronze недоступна: {exc}")

    if not rows or rows[0][0] is None:
        return SkipReason("в bronze ещё нет снапшотов")

    snapshot_id = str(rows[0][0])
    committed_at = rows[0][1]

    # Курсор хранит id последнего обработанного снапшота: сравнение
    # по времени было бы ненадёжным при перезапуске сенсора.
    if context.cursor == snapshot_id:
        return SkipReason(f"новых снапшотов нет (последний {snapshot_id})")

    return SensorResult(
        run_requests=[
            RunRequest(
                run_key=f"bronze-{snapshot_id}",
                tags={
                    "trigger": "bronze_new_data_sensor",
                    "snapshot_id": snapshot_id,
                    "committed_at": str(committed_at),
                },
            )
        ],
        cursor=snapshot_id,
    )


@sensor(
    name="orders_without_workflow_sensor",
    minimum_interval_seconds=600,
    default_status=DefaultSensorStatus.STOPPED,
    description=(
        "Находит заказы, которые застряли в статусе NEW дольше десяти "
        "минут.\n\n"
        "Такое возможно в одном случае: orders-svc закоммитил заказ, "
        "но не смог запустить Temporal-workflow (см. комментарий "
        "в CreateOrder). Заказ при этом валиден, событие в Kafka ушло, "
        "но никто не зарезервирует остаток. Сенсор делает эту ситуацию "
        "видимой, а не оставляет её тихой."
    ),
)
def orders_without_workflow_sensor(context: SensorEvaluationContext) -> SkipReason:
    # Сенсор диагностический: он не запускает джобу, а пишет в лог
    # и в своё состояние. Автоматически перезапускать workflow здесь
    # нельзя — это изменяющее действие, и решение о нём принимает человек.
    from .resources import ClickHouseResource

    clickhouse = ClickHouseResource()
    try:
        stuck = clickhouse.query_scalar(
            """
            SELECT count() FROM raw.orders FINAL
            WHERE is_deleted = 0
              AND status = 'NEW'
              AND created_at < now() - INTERVAL 10 MINUTE
            """
        )
    except Exception as exc:  # noqa: BLE001
        return SkipReason(f"ClickHouse недоступен: {exc}")

    count = int(stuck or 0)
    if count == 0:
        return SkipReason("застрявших заказов нет")

    context.log.warning(
        "найдено %d заказов в статусе NEW старше 10 минут: "
        "вероятно, не запустился Temporal-workflow. "
        "Проверьте Temporal UI и логи orders-svc.",
        count,
    )
    return SkipReason(
        f"обнаружено {count} застрявших заказов — требуется вмешательство человека"
    )


def today_utc() -> dt.date:
    return dt.datetime.now(dt.UTC).date()


__all__ = [
    "bronze_new_data_sensor",
    "cold_marts_job",
    "cold_marts_schedule",
    "hot_marts_job",
    "hot_marts_schedule",
    "orders_without_workflow_sensor",
    "platform_job",
    "platform_schedule",
]
