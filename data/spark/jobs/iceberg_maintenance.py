"""Обслуживание таблиц Iceberg: склейка файлов и удаление снапшотов.

Почему это обязательная, а не косметическая задача:

Flink пишет в bronze непрерывно и коммитит на каждом чекпоинте — раз
в 30 секунд. Это 2880 коммитов в сутки, и каждый создаёт новые файлы
данных и новый снапшот. Через неделю таблица превращается в сотни тысяч
мелких файлов, и запрос, который должен читать один день, вместо этого
открывает десятки тысяч объектов в S3. Запрос замедляется на порядок
не из-за объёма данных, а из-за их формы.

Три процедуры, и каждая решает свою часть:

  rewrite_data_files   склеивает мелкие файлы в файлы целевого размера
  rewrite_manifests    склеивает манифесты: при тысячах снапшотов
                       планирование запроса само становится дорогим
  expire_snapshots     удаляет старые снапшоты и осиротевшие файлы,
                       иначе S3 растёт бесконечно

Запускается ассетом Dagster по расписанию (ночью), а не из Flink:
обслуживание — батчевая операция, и смешивать её с потоковой записью
значило бы конкурировать за те же файлы.

Процедуры вызываются только из Spark: Trino их не реализует.
"""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass

from pyspark.sql import SparkSession

# Целевой размер файла. 128 МБ — компромисс: мельче даёт много объектов
# в S3, крупнее мешает параллельному чтению, потому что файл Parquet
# читается одной задачей на row group.
TARGET_FILE_SIZE_BYTES = 128 * 1024 * 1024

# Снапшоты старше этого срока удаляются. Неделя — это и срок time travel
# «посмотреть, как было до инцидента», и предел, после которого хранить
# историю метаданных дороже пользы.
SNAPSHOT_RETENTION_HOURS = 168

# Сколько последних снапшотов сохранять независимо от возраста: без этого
# на таблице, в которую давно не писали, expire_snapshots удалит всё,
# включая текущий.
MIN_SNAPSHOTS_TO_KEEP = 3


@dataclass
class TableStats:
    """Состояние таблицы до и после обслуживания."""

    table: str
    files_before: int
    files_after: int
    snapshots_before: int
    snapshots_after: int
    bytes_before: int
    bytes_after: int

    def report(self) -> str:
        saved = self.bytes_before - self.bytes_after
        return (
            f"{self.table}: файлов {self.files_before} → {self.files_after}, "
            f"снапшотов {self.snapshots_before} → {self.snapshots_after}, "
            f"объём {self.bytes_before / 1e6:.1f} МБ → {self.bytes_after / 1e6:.1f} МБ "
            f"({'освобождено' if saved > 0 else 'прирост'} {abs(saved) / 1e6:.1f} МБ)"
        )


def build_session() -> SparkSession:
    """Сессия Spark. Настройки каталога берутся из spark-defaults.conf."""
    return (
        SparkSession.builder.appName("bismar-iceberg-maintenance")
        .master(os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077"))
        .getOrCreate()
    )


def list_tables(spark: SparkSession, namespaces: list[str]) -> list[str]:
    """Перечисляет таблицы в указанных слоях.

    Таблицы не перечислены в коде: bronze пополняется потоковой джобой,
    и новая таблица-источник появляется там сама. Обслуживание, которое
    знает только о заранее известных таблицах, со временем перестаёт
    обслуживать половину данных.
    """
    tables: list[str] = []
    for ns in namespaces:
        try:
            rows = spark.sql(f"SHOW TABLES IN bismar.{ns}").collect()
        except Exception as exc:  # noqa: BLE001 — namespace может не существовать
            print(f"maintenance: пропускаю bismar.{ns}: {exc}", flush=True)
            continue
        for row in rows:
            tables.append(f"bismar.{ns}.{row['tableName']}")
    return tables


def measure(spark: SparkSession, table: str) -> tuple[int, int, int]:
    """Число файлов, число снапшотов и суммарный объём."""
    files = spark.sql(f"SELECT count(*) AS c, coalesce(sum(file_size_in_bytes), 0) AS b FROM {table}.files").collect()[0]
    snapshots = spark.sql(f"SELECT count(*) AS c FROM {table}.snapshots").collect()[0]["c"]
    return files["c"], snapshots, files["b"]


def maintain(spark: SparkSession, table: str) -> TableStats:
    """Обслуживает одну таблицу."""
    files_before, snapshots_before, bytes_before = measure(spark, table)
    print(f"maintenance: {table} — начинаю ({files_before} файлов)", flush=True)

    # 1. Склейка файлов данных.
    #
    # min-input-files=5 — порог, ниже которого склейка не стоит
    # перезаписи: переписать три файла, чтобы получить один, обычно
    # дороже, чем прочитать три.
    spark.sql(
        f"""
        CALL bismar.system.rewrite_data_files(
          table => '{table}',
          strategy => 'binpack',
          options => map(
            'target-file-size-bytes', '{TARGET_FILE_SIZE_BYTES}',
            'min-input-files', '5',
            'partial-progress.enabled', 'true',
            'max-concurrent-file-group-rewrites', '2'
          )
        )
        """
    ).show(truncate=False)

    # 2. Склейка манифестов.
    #
    # Отдельный шаг после склейки данных: rewrite_data_files создаёт
    # новые манифесты, и без этого шага их число только растёт.
    spark.sql(f"CALL bismar.system.rewrite_manifests(table => '{table}')").show(truncate=False)

    # 3. Удаление старых снапшотов.
    spark.sql(
        f"""
        CALL bismar.system.expire_snapshots(
          table => '{table}',
          older_than => TIMESTAMPADD(HOUR, -{SNAPSHOT_RETENTION_HOURS}, current_timestamp()),
          retain_last => {MIN_SNAPSHOTS_TO_KEEP}
        )
        """
    ).show(truncate=False)

    # 4. Осиротевшие файлы.
    #
    # Появляются после сбоя записи: файл записан, коммит не прошёл.
    # Порог в 3 дня обязателен — удалять свежие файлы опасно, их может
    # писать прямо сейчас работающая Flink-джоба.
    spark.sql(
        f"""
        CALL bismar.system.remove_orphan_files(
          table => '{table}',
          older_than => TIMESTAMPADD(DAY, -3, current_timestamp())
        )
        """
    ).show(truncate=False)

    files_after, snapshots_after, bytes_after = measure(spark, table)
    stats = TableStats(
        table=table,
        files_before=files_before,
        files_after=files_after,
        snapshots_before=snapshots_before,
        snapshots_after=snapshots_after,
        bytes_before=bytes_before,
        bytes_after=bytes_after,
    )
    print(f"maintenance: {stats.report()}", flush=True)
    return stats


def main() -> int:
    namespaces = (os.getenv("ICEBERG_NAMESPACES") or "bronze,silver,gold").split(",")
    only = sys.argv[1] if len(sys.argv) > 1 else None

    spark = build_session()
    try:
        tables = [only] if only else list_tables(spark, [ns.strip() for ns in namespaces])
        if not tables:
            print("maintenance: таблиц не найдено — профиль lake поднят, но данных ещё нет", flush=True)
            return 0

        print(f"maintenance: обслуживаю {len(tables)} таблиц", flush=True)
        results = []
        failures = []
        for table in tables:
            try:
                results.append(maintain(spark, table))
            except Exception as exc:  # noqa: BLE001
                # Сбой на одной таблице не должен останавливать обслуживание
                # остальных: иначе одна битая таблица заморозит весь lakehouse.
                print(f"maintenance: ОШИБКА на {table}: {exc}", file=sys.stderr, flush=True)
                failures.append((table, exc))

        print("\nmaintenance: итог")
        for stats in results:
            print(f"  {stats.report()}")

        if failures:
            print(f"\nmaintenance: с ошибкой {len(failures)} из {len(tables)} таблиц", file=sys.stderr)
            for table, exc in failures:
                print(f"  {table}: {exc}", file=sys.stderr)
            return 1
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
