"""Загрузка gold-витрин из Iceberg в Apache Cloudberry.

Зачем это нужно, если есть Trino: классический MPP-DWH остаётся
востребованным там, где нужны сложные многотабличные join-ы с
предсказуемым планом, UPDATE/DELETE на витринах и процедурный SQL —
того, чего Trino не делает. Профиль mpp демонстрирует именно этот путь.

Загрузка идёт через Spark JDBC, а не через PXF:
  * PXF требует отдельного развёртывания сервера расширений и настройки
    внешних таблиц на каждую витрину;
  * Spark уже поднят в профиле lake, у него уже есть доступ к Iceberg,
    и JDBC-драйвер Postgres лежит в его jars/ (Cloudberry совместим
    с Postgres по протоколу).

То есть выбор сделан не «потому что проще», а потому что второй
компонент (PXF) не даёт здесь ничего, кроме дополнительной поверхности
отказа.
"""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession

# Витрины, которые переносятся в MPP. Только gold: silver — промежуточный
# слой, и дублировать его в DWH незачем.
TABLES = (
    "gld_sales_monthly",
    "gld_sales_yoy",
    "gld_seasonality",
)


@dataclass
class LoadResult:
    table: str
    rows: int


def jdbc_url() -> str:
    host = os.getenv("CLOUDBERRY_HOST", "cloudberry")
    port = os.getenv("CLOUDBERRY_PORT", "5432")
    database = os.getenv("CLOUDBERRY_DB", "bismar_dwh")
    return f"jdbc:postgresql://{host}:{port}/{database}"


def jdbc_properties() -> dict[str, str]:
    return {
        "user": os.getenv("CLOUDBERRY_USER", "gpadmin"),
        "password": os.getenv("CLOUDBERRY_PASSWORD", ""),
        "driver": "org.postgresql.Driver",
        # Размер батча: мельче даёт лишние round-trip, крупнее упирается
        # в память координатора Cloudberry, через который идёт вся вставка.
        "batchsize": "10000",
        # Перезапись таблицы делается через TRUNCATE, а не DROP+CREATE:
        # DROP потерял бы распределение (DISTRIBUTED BY), которое задано
        # при создании, и Cloudberry пересоздал бы таблицу со случайным
        # распределением.
        "truncate": "true",
    }


def build_session() -> SparkSession:
    return (
        SparkSession.builder.appName("bismar-load-cloudberry")
        .master(os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077"))
        .getOrCreate()
    )


def ensure_distributed_tables(spark: SparkSession) -> None:
    """Создаёт таблицы с явным распределением, если их ещё нет.

    Это главная причина, по которой загрузка не сводится к
    `df.write.jdbc(mode="overwrite")`: без явного `DISTRIBUTED BY`
    Cloudberry выберет распределение сам, и многотабличные join-ы
    потребуют перераспределения данных при каждом запросе — то есть
    пропадёт ровно то, ради чего MPP и ставят.
    """
    import psycopg

    dsn = (
        f"postgresql://{os.getenv('CLOUDBERRY_USER', 'gpadmin')}:"
        f"{os.getenv('CLOUDBERRY_PASSWORD', '')}@"
        f"{os.getenv('CLOUDBERRY_HOST', 'cloudberry')}:"
        f"{os.getenv('CLOUDBERRY_PORT', '5432')}/"
        f"{os.getenv('CLOUDBERRY_DB', 'bismar_dwh')}"
    )

    ddl = {
        "gld_sales_monthly": """
            CREATE TABLE IF NOT EXISTS gld_sales_monthly (
                period_month    timestamp NOT NULL,
                region          text      NOT NULL,
                category        text      NOT NULL,
                manager_id      text,
                orders_count    bigint,
                customers_count bigint,
                items_count     bigint,
                revenue_minor   bigint,
                cost_minor      bigint,
                margin_minor    bigint
            )
            -- Распределение по региону и категории: это ключи, по которым
            -- идут аналитические join-ы и группировки. Распределение
            -- по месяцу дало бы перекос — свежий месяц на одном сегменте.
            DISTRIBUTED BY (region, category)
            -- Партиционирование по месяцу: запрос за квартал читает три
            -- партиции вместо всей таблицы.
            PARTITION BY RANGE (period_month)
            (START (date '2024-01-01') END (date '2030-01-01')
             EVERY (interval '1 month'))
        """,
        "gld_sales_yoy": """
            CREATE TABLE IF NOT EXISTS gld_sales_yoy (
                period_month            timestamp NOT NULL,
                region                  text,
                category                text,
                revenue_minor           bigint,
                revenue_minor_prev_year bigint,
                margin_minor            bigint,
                margin_minor_prev_year  bigint,
                orders_count            bigint,
                orders_count_prev_year  bigint,
                revenue_delta_minor     bigint,
                revenue_growth_percent  double precision
            )
            DISTRIBUTED BY (region, category)
        """,
        "gld_seasonality": """
            CREATE TABLE IF NOT EXISTS gld_seasonality (
                category                text NOT NULL,
                month_number            bigint,
                avg_revenue_minor       double precision,
                avg_month_revenue_minor double precision,
                seasonality_index       double precision,
                years_observed          bigint,
                is_reliable             boolean
            )
            DISTRIBUTED BY (category)
        """,
    }

    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            for table, statement in ddl.items():
                print(f"load-cloudberry: обеспечиваю таблицу {table}", flush=True)
                cur.execute(statement)


def load_table(spark: SparkSession, table: str) -> LoadResult:
    print(f"load-cloudberry: читаю iceberg.gold.{table}", flush=True)
    df: DataFrame = spark.table(f"bismar.gold.{table}")
    rows = df.count()

    if rows == 0:
        print(
            f"load-cloudberry: {table} пуста — пропускаю. "
            "Витрины gold собираются заданием cold_marts в Dagster.",
            flush=True,
        )
        return LoadResult(table=table, rows=0)

    print(f"load-cloudberry: пишу {rows} строк в Cloudberry", flush=True)
    (
        df.write.mode("overwrite")
        .option("truncate", "true")
        .jdbc(url=jdbc_url(), table=table, properties=jdbc_properties())
    )
    return LoadResult(table=table, rows=rows)


def main() -> int:
    only = sys.argv[1] if len(sys.argv) > 1 else None
    tables = (only,) if only else TABLES

    spark = build_session()
    try:
        ensure_distributed_tables(spark)

        results: list[LoadResult] = []
        failures: list[tuple[str, Exception]] = []
        for table in tables:
            try:
                results.append(load_table(spark, table))
            except Exception as exc:  # noqa: BLE001
                # Сбой на одной витрине не должен останавливать остальные:
                # иначе одна проблемная таблица блокирует весь перенос.
                print(f"load-cloudberry: ОШИБКА на {table}: {exc}", file=sys.stderr, flush=True)
                failures.append((table, exc))

        print("\nload-cloudberry: итог")
        for result in results:
            print(f"  {result.table}: {result.rows} строк")

        if failures:
            print(f"\nload-cloudberry: с ошибкой {len(failures)} таблиц", file=sys.stderr)
            return 1
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
