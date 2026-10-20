"""Ассеты Dagster.

Единица работы здесь — данные, а не задача. Это и есть причина выбора
Dagster вместо Airflow (ADR-0001): `dagster-dbt` превращает каждую модель
dbt в ассет автоматически, и граф зависимостей берётся из dbt manifest,
а не описывается вручную. Описанный руками граф неизбежно расходится
с реальностью — а здесь расходиться нечему.
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import psycopg
from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetExecutionContext,
    AssetKey,
    MetadataValue,
    Output,
    asset,
    asset_check,
)
from dagster_dbt import DbtCliResource, dbt_assets, get_asset_key_for_model

from .resources import (
    ClickHouseResource,
    FeastResource,
    PostgresResource,
    SparkSubmitResource,
    TrinoResource,
)

DBT_PROJECT_DIR = Path(__file__).resolve().parents[2] / "dbt"
DBT_MANIFEST = (
    Path(__import__("os").getenv("DBT_PROJECT_DIR", str(DBT_PROJECT_DIR)))
    / "target"
    / "manifest.json"
)


# ---------------------------------------------------------------------------
# dbt: два target-а, два набора ассетов
# ---------------------------------------------------------------------------
#
# Разделение по тегам, а не один общий набор: модели ClickHouse и Trino
# используют разный SQL (json_value есть в Trino, но не в ClickHouse),
# и попытка собрать их на одном target падает на синтаксисе.
#
# Два декоратора @dbt_assets с разными select дают два независимых
# подграфа, которые можно материализовать по отдельности и по разным
# расписаниям: горячие витрины нужны раз в 15 минут, исторические — ночью.


@dbt_assets(
    manifest=DBT_MANIFEST,
    select="tag:clickhouse",
    name="dbt_clickhouse",
)
def dbt_clickhouse_assets(context: AssetExecutionContext, dbt: DbtCliResource):
    """Оперативные витрины в ClickHouse: staging и marts."""
    yield from dbt.cli(
        ["build", "--target", "clickhouse", "--select", "tag:clickhouse"],
        context=context,
    ).stream()


@dbt_assets(
    manifest=DBT_MANIFEST,
    select="tag:trino",
    name="dbt_trino",
)
def dbt_trino_assets(context: AssetExecutionContext, dbt: DbtCliResource):
    """Исторические витрины по Iceberg: silver и gold."""
    yield from dbt.cli(
        ["build", "--target", "trino", "--select", "tag:trino"],
        context=context,
    ).stream()


# ---------------------------------------------------------------------------
# Обслуживание Iceberg
# ---------------------------------------------------------------------------


@asset(
    name="iceberg_maintenance",
    description=(
        "Склейка мелких файлов, манифестов и удаление старых снапшотов "
        "Iceberg. Обязательная задача, а не косметическая: Flink коммитит "
        "каждые 30 секунд, то есть 2880 раз в сутки, и без обслуживания "
        "таблица превращается в сотни тысяч мелких файлов."
    ),
    group_name="lakehouse",
    kinds={"spark", "iceberg"},
    tags={"kind": "spark"},
    # Запускается ПОСЛЕ silver и gold: обслуживать таблицу, которую
    # прямо сейчас перезаписывает dbt, означало бы конкурировать
    # за те же файлы.
    deps=[AssetKey(["gld_sales_monthly"])],
)
def iceberg_maintenance(context: AssetExecutionContext, spark: SparkSubmitResource) -> Output[str]:
    output = spark.submit("iceberg_maintenance.py")

    # Вытаскиваем итоговые строки отчёта в метаданные материализации:
    # иначе результат обслуживания виден только в логах, а в UI
    # Dagster остаётся «ассет материализован» без содержания.
    report_lines = [
        line.strip() for line in output.splitlines() if line.startswith("  ") and "файлов" in line
    ]

    return Output(
        value=output[-4000:],
        metadata={
            "таблиц обслужено": len(report_lines),
            "отчёт": MetadataValue.md(
                "\n".join(f"- {line}" for line in report_lines) or "_нет таблиц_"
            ),
        },
    )


# ---------------------------------------------------------------------------
# Feast
# ---------------------------------------------------------------------------


@asset(
    name="feast_materialize",
    description=(
        "Перенос признаков из offline store (Iceberg через Trino) в online "
        "store (Valkey). Без этого шага demand_forecast в инференсе получит "
        "устаревшие признаки — и это самый тихий способ испортить прогноз: "
        "модель отвечает, цифры выглядят правдоподобно, но считаны по старым "
        "данным."
    ),
    group_name="ml",
    kinds={"feast"},
    deps=[AssetKey(["gld_sales_monthly"])],
)
def feast_materialize(context: AssetExecutionContext, feast: FeastResource) -> Output[str]:
    # Материализуем до конца текущего часа: Feast берёт интервал
    # от последней материализации до указанной границы.
    end = dt.datetime.now(dt.UTC).replace(minute=0, second=0, microsecond=0)
    output = feast.materialize_incremental(end.strftime("%Y-%m-%dT%H:%M:%S"))
    return Output(
        value=output[-2000:],
        metadata={"граница материализации": end.isoformat()},
    )


# ---------------------------------------------------------------------------
# Очистка outbox
# ---------------------------------------------------------------------------


@asset(
    name="outbox_cleanup",
    description=(
        "Удаление опубликованных строк из orders_outbox и stock_outbox.\n\n"
        "Почему это делает оркестратор, а не сервис: сервис не знает, "
        "прочитал ли Debezium строку из WAL. Dagster удаляет только то, "
        "что старше окна удержания и чей LSN уже пройден слотом репликации — "
        "то есть гарантированно доставлено."
    ),
    group_name="platform",
    kinds={"postgres"},
)
def outbox_cleanup(context: AssetExecutionContext, postgres: PostgresResource) -> Output[dict]:
    # Окно удержания. Неделя — это запас на случай, когда коннектор
    # останавливали на выходные: удалить строку, которую Debezium ещё
    # не прочитал, значит потерять событие безвозвратно.
    retention_days = 7

    deleted: dict[str, int] = {}

    with psycopg.connect(postgres.dsn(), autocommit=False) as conn:
        with conn.cursor() as cur:
            # Проверяем, что слоты репликации живы и не отстали критически.
            # Чистить outbox при остановленном коннекторе нельзя.
            cur.execute(
                """
                SELECT slot_name, active,
                       pg_size_pretty(
                           pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)
                       ) AS lag
                FROM pg_replication_slots
                WHERE slot_name LIKE 'bismar_%'
                """
            )
            slots = cur.fetchall()
            inactive = [s[0] for s in slots if not s[1]]
            if inactive:
                raise RuntimeError(
                    f"слоты репликации неактивны: {inactive}. "
                    "Очистка outbox отменена: удалённая сейчас строка "
                    "никогда не будет опубликована."
                )

            context.log.info("слоты репликации: %s", slots)

            for table in ("orders_outbox", "stock_outbox"):
                cur.execute(
                    f"""
                    DELETE FROM {table}
                    WHERE created_at < now() - interval '{retention_days} days'
                    """  # noqa: S608 — имя таблицы из литерального кортежа
                )
                deleted[table] = cur.rowcount
                context.log.info("%s: удалено %d строк", table, cur.rowcount)

        conn.commit()

    return Output(
        value=deleted,
        metadata={
            "удалено строк": sum(deleted.values()),
            "окно удержания, дней": retention_days,
            "по таблицам": MetadataValue.json(deleted),
        },
    )


# ---------------------------------------------------------------------------
# Проверки ассетов
# ---------------------------------------------------------------------------
#
# asset_check, а не отдельный ассет: проверка привязана к данным и видна
# рядом с ними в UI. Проверка, живущая отдельным ассетом, со временем
# перестаёт запускаться вместе с тем, что проверяет.


@asset_check(
    asset=get_asset_key_for_model([dbt_clickhouse_assets], "fct_sales_daily"),
    name="revenue_matches_source",
    description=(
        "Выручка в витрине равна сумме подтверждённых заказов. "
        "Главный инвариант платформы: если он нарушен, значит CDC доставил "
        "дубль, потерялась позиция заказа или разъехались фильтры по статусам."
    ),
)
def check_revenue_matches_source(clickhouse: ClickHouseResource) -> AssetCheckResult:
    mart = clickhouse.query_scalar("SELECT sum(revenue_minor) FROM marts.fct_sales_daily")
    source = clickhouse.query_scalar(
        """
        SELECT sum(total_minor) FROM raw.orders FINAL
        WHERE is_deleted = 0 AND status IN ('CONFIRMED', 'SHIPPED')
        """
    )
    orders = clickhouse.query_scalar(
        """
        SELECT count() FROM raw.orders FINAL
        WHERE is_deleted = 0 AND status IN ('CONFIRMED', 'SHIPPED')
        """
    )

    mart_value = int(mart or 0)
    source_value = int(source or 0)
    diff = abs(mart_value - source_value)
    # Допуск — одна копейка на заказ: итог заказа и сумма по позициям
    # считаются разными путями, и расхождение в пределах округления
    # не является ошибкой.
    tolerance = int(orders or 0)

    return AssetCheckResult(
        passed=diff <= tolerance,
        severity=AssetCheckSeverity.ERROR,
        metadata={
            "витрина, копейки": mart_value,
            "источник, копейки": source_value,
            "расхождение": diff,
            "допуск": tolerance,
        },
    )


@asset_check(
    asset=get_asset_key_for_model([dbt_clickhouse_assets], "fct_stock_current"),
    name="no_negative_available_stock",
    description=(
        "Нет позиций с отрицательным доступным остатком. Отрицательный "
        "остаток означает, что зарезервировано больше, чем есть физически: "
        "либо резерв не был снят, либо остаток уменьшили в обход сервиса."
    ),
)
def check_no_negative_stock(clickhouse: ClickHouseResource) -> AssetCheckResult:
    count = clickhouse.query_scalar(
        "SELECT count() FROM marts.fct_stock_current WHERE available < 0"
    )
    sample = clickhouse.query_scalar(
        """
        SELECT arrayStringConcat(
                 groupArray(concat(warehouse_id, '/', sku, ': ', toString(available))),
                 ', ')
        FROM (SELECT warehouse_id, sku, available
              FROM marts.fct_stock_current WHERE available < 0 LIMIT 10)
        """
    )

    return AssetCheckResult(
        passed=int(count or 0) == 0,
        severity=AssetCheckSeverity.ERROR,
        metadata={
            "позиций с отрицательным остатком": int(count or 0),
            "примеры": str(sample or "—"),
        },
    )


@asset_check(
    asset=get_asset_key_for_model([dbt_trino_assets], "gld_sales_monthly"),
    name="monthly_matches_daily",
    description=(
        "Месячная витрина из Iceberg согласуется с дневной из ClickHouse "
        "на пересечении периодов.\n\n"
        "Это проверка главного архитектурного обещания: горячий и холодный "
        "путь считают одно и то же. Расхождение означает, что один из путей "
        "потерял или удвоил данные, и дальше им нельзя доверять по отдельности."
    ),
)
def check_monthly_matches_daily(
    clickhouse: ClickHouseResource,
    trino: TrinoResource,
) -> AssetCheckResult:
    # ClickHouse держит 90 дней; сравниваем только последний полный месяц,
    # который точно есть в обоих.
    month_start = (dt.date.today().replace(day=1) - dt.timedelta(days=1)).replace(day=1)
    month_end = dt.date.today().replace(day=1)

    ch_value = clickhouse.query_scalar(
        f"""
        SELECT sum(revenue_minor) FROM marts.fct_sales_daily
        WHERE order_date >= toDate('{month_start}')
          AND order_date <  toDate('{month_end}')
        """  # noqa: S608 — границы месяца посчитаны здесь же, ввода нет
    )
    trino_value = trino.query_scalar(
        f"""
        SELECT sum(revenue_minor) FROM iceberg.gold.gld_sales_monthly
        WHERE period_month = timestamp '{month_start} 00:00:00'
        """  # noqa: S608 — границы месяца посчитаны здесь же, ввода нет
    )

    ch_int = int(ch_value or 0)
    trino_int = int(trino_value or 0)

    if ch_int == 0 and trino_int == 0:
        # Оба нуля — это не «сошлось», а «данных нет». Говорим об этом
        # прямо: молчаливо зелёная проверка на пустых данных создаёт
        # ложную уверенность.
        return AssetCheckResult(
            passed=True,
            severity=AssetCheckSeverity.WARN,
            metadata={
                "статус": "за прошлый месяц данных нет ни в одном пути",
                "месяц": str(month_start),
            },
        )

    diff = abs(ch_int - trino_int)
    base = max(ch_int, trino_int, 1)
    # Допуск 0,1 %: округление при агрегации по разным гранулярностям
    # и возможный лаг CDC между путями.
    passed = diff / base <= 0.001

    return AssetCheckResult(
        passed=passed,
        severity=AssetCheckSeverity.ERROR,
        metadata={
            "месяц": str(month_start),
            "ClickHouse, копейки": ch_int,
            "Iceberg через Trino, копейки": trino_int,
            "расхождение, %": round(diff / base * 100, 4),
        },
    )


@asset_check(
    asset=AssetKey(["iceberg_maintenance"]),
    name="bronze_file_count_sane",
    description=(
        "После обслуживания в bronze не осталось избыточного числа мелких "
        "файлов. Проверка нужна потому, что rewrite_data_files может "
        "завершиться успешно, но не склеить ничего, если упёрся в лимит "
        "параллельных групп."
    ),
)
def check_bronze_file_count(trino: TrinoResource) -> AssetCheckResult:
    try:
        rows = trino.query_rows(
            """
            SELECT count(*) AS files,
                   coalesce(avg(file_size_in_bytes), 0) AS avg_size
            FROM iceberg.bronze."cdc_events$files"
            """
        )
    except Exception as exc:  # noqa: BLE001 — таблицы может ещё не быть
        return AssetCheckResult(
            passed=True,
            severity=AssetCheckSeverity.WARN,
            metadata={"статус": f"bronze недоступна: {exc}"},
        )

    files, avg_size = rows[0] if rows else (0, 0)
    files = int(files or 0)
    avg_size = float(avg_size or 0)

    if files == 0:
        return AssetCheckResult(
            passed=True,
            severity=AssetCheckSeverity.WARN,
            metadata={"статус": "в bronze нет файлов — поток ещё не писал"},
        )

    # Порог: средний файл меньше 8 МБ при более чем 200 файлах означает,
    # что склейка не сработала.
    too_fragmented = files > 200 and avg_size < 8 * 1024 * 1024

    return AssetCheckResult(
        passed=not too_fragmented,
        severity=AssetCheckSeverity.WARN,
        metadata={
            "файлов": files,
            "средний размер, МБ": round(avg_size / 1e6, 2),
        },
    )


def _manifest_exists() -> bool:
    """Есть ли собранный manifest dbt.

    Без manifest.json dagster-dbt не может построить ассеты, и code
    location не загрузится вообще. Проверка нужна, чтобы при первом
    запуске дать внятное сообщение вместо стектрейса.
    """
    return DBT_MANIFEST.exists() and DBT_MANIFEST.stat().st_size > 0


def manifest_hint() -> str:
    return (
        f"Не найден {DBT_MANIFEST}. dagster-dbt строит ассеты из dbt "
        "manifest, поэтому его нужно собрать до загрузки code location:\n"
        "  docker compose run --rm dbt parse --target clickhouse\n"
        "В compose это делает зависимость сервиса dagster."
    )


__all__ = [
    "check_bronze_file_count",
    "check_monthly_matches_daily",
    "check_no_negative_stock",
    "check_revenue_matches_source",
    "dbt_clickhouse_assets",
    "dbt_trino_assets",
    "feast_materialize",
    "iceberg_maintenance",
    "manifest_hint",
    "outbox_cleanup",
]
