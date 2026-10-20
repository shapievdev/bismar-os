"""Feast feature definitions for BISMAR.

Two entities, two feature views, one source of truth each.

The features themselves are computed by dbt in the Iceberg gold layer
(gld_sku_features_daily, gld_customer_features_daily) and are covered by
dbt contracts and tests there. Feast is not a second implementation of
them — it is the delivery mechanism: the same rows serve training
(point-in-time join against Trino) and inference (last value from
Valkey). Re-deriving a window function in Python here is exactly how
train/serve skew is born.
"""

from datetime import timedelta

from feast import Entity, FeatureView, Field, ValueType
from feast.infra.offline_stores.contrib.trino_offline_store.trino_source import (
    TrinoSource,
)
from feast.types import Float64, Int64

# ---------------------------------------------------------------------------
# Entities
# ---------------------------------------------------------------------------

sku = Entity(
    name="sku",
    join_keys=["sku"],
    value_type=ValueType.STRING,
    description="Артикул товара, например SKU-000123.",
)

customer = Entity(
    name="customer",
    join_keys=["customer_id"],
    value_type=ValueType.STRING,
    description="Клиент B2B. Атрибуты manager_id и region живут в витрине "
    "dim_customer, здесь — только поведенческие признаки.",
)

# ---------------------------------------------------------------------------
# Sources
# ---------------------------------------------------------------------------

# Таблицы gold-слоя, собранные dbt. Схема и каталог не прописаны
# жёстко: тот же репозиторий поднимается и на локальном Trino,
# и в облаке.
sku_features_source = TrinoSource(
    name="sku_features_daily",
    table="gold.gld_sku_features_daily",
    timestamp_field="event_timestamp",
    description="Признаки артикула по дням из Iceberg.",
)

customer_features_source = TrinoSource(
    name="customer_features_daily",
    table="gold.gld_customer_features_daily",
    timestamp_field="event_timestamp",
    description="Признаки клиента по дням из Iceberg.",
)

# ---------------------------------------------------------------------------
# Feature views
# ---------------------------------------------------------------------------

# TTL 14 дней.
#
# Обоснование: строки существуют только за дни с продажами, поэтому TTL
# отвечает на вопрос «сколько признак остаётся актуальным, если товар
# не продавался». Две недели без продаж — ещё рабочая ситуация для
# сезонной позиции. Больше месяца — уже не «текущая скорость продаж»,
# и прогноз по такому признаку был бы хуже отсутствия прогноза,
# потому что выглядел бы правдоподобно.
sku_features = FeatureView(
    name="sku_features",
    entities=[sku],
    ttl=timedelta(days=14),
    schema=[
        Field(name="qty_sold_1d", dtype=Int64),
        Field(name="qty_sold_7d", dtype=Int64),
        Field(name="qty_sold_30d", dtype=Int64),
        Field(name="revenue_30d_minor", dtype=Int64),
        Field(name="orders_30d", dtype=Int64),
        Field(name="days_with_sales_30d", dtype=Int64),
        Field(name="avg_daily_qty_30d", dtype=Float64),
        Field(name="avg_daily_qty_7d", dtype=Float64),
        Field(name="sales_day_share_30d", dtype=Float64),
    ],
    source=sku_features_source,
    online=True,
    tags={"domain": "logistics", "owner": "data-platform"},
)

customer_features = FeatureView(
    name="customer_features",
    entities=[customer],
    ttl=timedelta(days=60),
    schema=[
        Field(name="orders_7d", dtype=Int64),
        Field(name="orders_30d", dtype=Int64),
        Field(name="orders_365d", dtype=Int64),
        Field(name="revenue_7d_minor", dtype=Int64),
        Field(name="revenue_30d_minor", dtype=Int64),
        Field(name="average_order_value_minor", dtype=Float64),
        Field(name="order_interval_days_365d", dtype=Float64),
        Field(name="days_since_previous_order", dtype=Int64),
    ],
    source=customer_features_source,
    online=True,
    tags={"domain": "commerce", "owner": "data-platform"},
)

# Признаки, которые модель прогноза спроса использует на входе.
# Перечислены здесь, а не в train.py, чтобы обучение и сервинг брали
# один и тот же список: расхождение порядка колонок между обучением
# и инференсом даёт не ошибку, а тихо неверный прогноз.
DEMAND_FORECAST_FEATURES = [
    "sku_features:qty_sold_1d",
    "sku_features:qty_sold_7d",
    "sku_features:qty_sold_30d",
    "sku_features:avg_daily_qty_7d",
    "sku_features:avg_daily_qty_30d",
    "sku_features:days_with_sales_30d",
    "sku_features:sales_day_share_30d",
]
