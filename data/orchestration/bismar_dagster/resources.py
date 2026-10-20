"""Ресурсы Dagster: подключения, которые нужны ассетам.

Ресурсы, а не глобальные клиенты, нужны по одной практической причине:
ассет, который создаёт соединение сам, нельзя запустить в тесте без
поднятой базы. Ресурс подменяется, и логика ассета проверяется отдельно
от инфраструктуры.
"""

from __future__ import annotations

import os
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import clickhouse_connect
import trino
from dagster import ConfigurableResource, get_dagster_logger
from dagster_dbt import DbtCliResource

DBT_PROJECT_DIR = Path(os.getenv("DBT_PROJECT_DIR", "/opt/dagster/dbt"))
DBT_PROFILES_DIR = Path(os.getenv("DBT_PROFILES_DIR", str(DBT_PROJECT_DIR)))


def dbt_resource() -> DbtCliResource:
    """dbt как ресурс Dagster.

    Проект монтируется, а не копируется в образ: правка модели должна
    подхватываться без пересборки образа Dagster.
    """
    return DbtCliResource(
        project_dir=str(DBT_PROJECT_DIR),
        profiles_dir=str(DBT_PROFILES_DIR),
        # Телеметрия dbt отключена: окружение может работать в закрытом
        # контуре, и исходящий запрос при каждом вызове там просто зависает.
        global_config_flags=["--no-send-anonymous-usage-stats"],
    )


class ClickHouseResource(ConfigurableResource):
    """Подключение к ClickHouse для проверок и обслуживания витрин."""

    host: str = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    port: int = int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123"))
    username: str = os.getenv("CLICKHOUSE_USER", "bismar")
    password: str = os.getenv("CLICKHOUSE_PASSWORD", "")
    database: str = os.getenv("CLICKHOUSE_DB_MARTS", "marts")

    @contextmanager
    def client(self) -> Iterator[clickhouse_connect.driver.Client]:
        client = clickhouse_connect.get_client(
            host=self.host,
            port=self.port,
            username=self.username,
            password=self.password,
            database=self.database,
        )
        try:
            yield client
        finally:
            client.close()

    def query_scalar(self, sql: str) -> object:
        """Одно значение. Используется проверками качества."""
        with self.client() as client:
            result = client.query(sql)
            if not result.result_rows:
                return None
            return result.result_rows[0][0]


class TrinoResource(ConfigurableResource):
    """Подключение к Trino для проверок по Iceberg и федеративных сверок."""

    host: str = os.getenv("TRINO_HOST", "trino")
    port: int = int(os.getenv("TRINO_PORT", "8080"))
    user: str = os.getenv("TRINO_USER", "bismar")
    catalog: str = os.getenv("TRINO_CATALOG", "iceberg")
    schema: str = os.getenv("TRINO_SCHEMA", "gold")

    @contextmanager
    def connection(self) -> Iterator[trino.dbapi.Connection]:
        conn = trino.dbapi.connect(
            host=self.host,
            port=self.port,
            user=self.user,
            catalog=self.catalog,
            schema=self.schema,
            http_scheme="http",
        )
        try:
            yield conn
        finally:
            conn.close()

    def query_scalar(self, sql: str) -> object:
        with self.connection() as conn:
            cur = conn.cursor()
            cur.execute(sql)
            row = cur.fetchone()
            return row[0] if row else None

    def query_rows(self, sql: str) -> list[tuple]:
        with self.connection() as conn:
            cur = conn.cursor()
            cur.execute(sql)
            return cur.fetchall()


class PostgresResource(ConfigurableResource):
    """Подключение к координатору Citus.

    Нужно одному ассету — очистке опубликованных строк outbox. Это именно
    задача оркестратора: сервис не должен удалять то, что ещё может быть
    не доставлено, а Dagster знает, что Debezium уже прошёл по WAL.
    """

    host: str = os.getenv("PG_COORDINATOR_HOST", "citus-coordinator")
    port: int = int(os.getenv("PG_PORT", "5432"))
    user: str = os.getenv("POSTGRES_USER", "bismar")
    password: str = os.getenv("POSTGRES_PASSWORD", "")
    database: str = os.getenv("POSTGRES_DB", "bismar")

    def dsn(self) -> str:
        return (
            f"postgresql://{self.user}:{self.password}"
            f"@{self.host}:{self.port}/{self.database}"
        )


class SparkSubmitResource(ConfigurableResource):
    """Запуск Spark-джоб через spark-submit.

    Отдельный ресурс, а не dagster-pyspark с локальной сессией: джоба
    обслуживания Iceberg должна выполняться на кластере Spark, где лежат
    iceberg-runtime и бандл AWS. Локальная сессия в контейнере Dagster
    их не увидит.
    """

    master_url: str = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
    jobs_dir: str = os.getenv("SPARK_JOBS_DIR", "/opt/dagster/spark/jobs")
    timeout_seconds: int = 3600

    def submit(self, script: str, args: list[str] | None = None) -> str:
        """Запускает джобу и возвращает её вывод.

        Падает с исключением при ненулевом коде возврата: Dagster должен
        увидеть неуспех, а не записать материализацию ассета, которой
        не было.
        """
        logger = get_dagster_logger()
        script_path = Path(self.jobs_dir) / script
        command = [
            "spark-submit",
            "--master",
            self.master_url,
            "--deploy-mode",
            "client",
            str(script_path),
            *(args or []),
        ]

        logger.info("spark-submit: %s", " ".join(command))
        result = subprocess.run(  # noqa: S603 — команда собрана из констант
            command,
            capture_output=True,
            text=True,
            timeout=self.timeout_seconds,
            check=False,
        )

        if result.stdout:
            logger.info("spark stdout:\n%s", result.stdout[-8000:])
        if result.stderr:
            logger.warning("spark stderr:\n%s", result.stderr[-4000:])

        if result.returncode != 0:
            raise RuntimeError(
                f"spark-submit {script} завершился с кодом {result.returncode}. "
                f"Последние строки stderr:\n{result.stderr[-2000:]}"
            )
        return result.stdout


class FeastResource(ConfigurableResource):
    """Материализация признаков Feast.

    `feast materialize-incremental` вызывается как процесс, а не через
    Python API: у Feast API материализации меняется между минорными
    версиями, а CLI стабилен.
    """

    repo_path: str = os.getenv("FEAST_REPO_PATH", "/opt/dagster/feature_repo")
    timeout_seconds: int = 1800

    def materialize_incremental(self, end_date: str) -> str:
        logger = get_dagster_logger()
        command = [
            "feast",
            "-c",
            self.repo_path,
            "materialize-incremental",
            end_date,
        ]
        logger.info("feast: %s", " ".join(command))
        result = subprocess.run(  # noqa: S603
            command,
            capture_output=True,
            text=True,
            timeout=self.timeout_seconds,
            check=False,
        )
        if result.stdout:
            logger.info("feast stdout:\n%s", result.stdout[-4000:])
        if result.returncode != 0:
            raise RuntimeError(
                f"feast materialize-incremental завершился с кодом "
                f"{result.returncode}:\n{result.stderr[-2000:]}"
            )
        return result.stdout
