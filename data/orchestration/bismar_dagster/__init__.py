"""Code location Dagster для BISMAR AI OS.

Собирает ассеты, проверки, задания, расписания и сенсоры в одно
определение. Dagster загружает именно этот модуль — путь задан
в deploy/compose/conf/dagster/workspace.yaml.
"""

from __future__ import annotations

from dagster import Definitions, load_assets_from_modules

from . import assets as assets_module
from .assets import (
    check_bronze_file_count,
    check_monthly_matches_daily,
    check_no_negative_stock,
    check_revenue_matches_source,
    manifest_hint,
)
from .resources import (
    ClickHouseResource,
    FeastResource,
    PostgresResource,
    SparkSubmitResource,
    TrinoResource,
    dbt_resource,
)
from .schedules import (
    bronze_new_data_sensor,
    cold_marts_job,
    cold_marts_schedule,
    hot_marts_job,
    hot_marts_schedule,
    orders_without_workflow_sensor,
    platform_job,
    platform_schedule,
)

# Понятная ошибка вместо стектрейса, если dbt manifest не собран:
# dagster-dbt строит ассеты из него, и без manifest.json code location
# не загружается вообще.
if not assets_module.DBT_MANIFEST.exists():
    raise RuntimeError(manifest_hint())


defs = Definitions(
    assets=load_assets_from_modules([assets_module]),
    asset_checks=[
        check_revenue_matches_source,
        check_no_negative_stock,
        check_monthly_matches_daily,
        check_bronze_file_count,
    ],
    jobs=[hot_marts_job, cold_marts_job, platform_job],
    schedules=[hot_marts_schedule, cold_marts_schedule, platform_schedule],
    sensors=[bronze_new_data_sensor, orders_without_workflow_sensor],
    resources={
        "dbt": dbt_resource(),
        "clickhouse": ClickHouseResource(),
        "trino": TrinoResource(),
        "postgres": PostgresResource(),
        "spark": SparkSubmitResource(),
        "feast": FeastResource(),
    },
)

__all__ = ["defs"]
