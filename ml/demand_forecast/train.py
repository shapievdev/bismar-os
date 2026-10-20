"""Train the demand forecast model and register it in MLflow.

What this does, in order:

1. builds the training set from the Iceberg gold layer over Trino —
   the same tables Feast serves from, joined point-in-time in SQL
   (see load_training_frame for why not get_historical_features),
2. trains a gradient-boosting regressor on it,
3. logs parameters, metrics and the model to MLflow,
4. registers the model and moves it to the configured alias — but only if
   it beats the currently deployed one.

Point four is the part that matters. A training script that always
promotes its output makes the registry a log of attempts rather than a
record of what is deployed, and a worse model reaches production the
moment someone retrains on a bad day's data.

The target is 14-day demand: the sum of quantity sold over the two weeks
AFTER the feature timestamp. Shifting that window is the one thing that
cannot be fixed later by better features — a model trained on an
overlapping window predicts the past.
"""

from __future__ import annotations

import logging
import os
import sys

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
import trino
from mlflow.tracking import MlflowClient
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("demand-forecast-train")

HORIZON_DAYS = int(os.environ.get("FORECAST_HORIZON_DAYS", "14"))
MODEL_NAME = os.environ.get("MODEL_NAME", "demand_forecast")
MODEL_ALIAS = os.environ.get("MODEL_ALIAS", "production")
# Доля данных в тесте. Разделение по времени, не случайное: случайный
# split на временном ряде даёт модель, которая «предсказывает» то, что
# уже видела.
TEST_FRACTION = float(os.environ.get("TEST_FRACTION", "0.2"))
MIN_TRAINING_ROWS = int(os.environ.get("MIN_TRAINING_ROWS", "500"))

FEATURE_COLUMNS = [
    "qty_sold_1d",
    "qty_sold_7d",
    "qty_sold_30d",
    "avg_daily_qty_7d",
    "avg_daily_qty_30d",
    "days_with_sales_30d",
    "sales_day_share_30d",
]


def trino_connection() -> trino.dbapi.Connection:
    return trino.dbapi.connect(
        host=os.environ.get("TRINO_HOST", "trino"),
        port=int(os.environ.get("TRINO_PORT", "8080")),
        user=os.environ.get("TRINO_USER", "bismar"),
        catalog=os.environ.get("TRINO_CATALOG", "iceberg"),
        schema=os.environ.get("TRINO_SCHEMA", "gold"),
        http_scheme="http",
    )


def load_training_frame() -> pd.DataFrame:
    """Build features and target in one query against the gold layer.

    Feast's get_historical_features would do the point-in-time join, but
    the target has to come from the same query anyway — it is a forward
    window over the same table — and splitting it into "entity dataframe
    from SQL, features from Feast" would run two scans of the same data
    to produce one frame. The feature definitions still live in Feast:
    serving reads them from there, and the column list below is imported
    from the same module.

    The join condition is the whole point: features as of day D, target
    over (D, D + horizon]. An off-by-one here leaks the answer into the
    inputs and produces an impressively wrong model.
    """
    query = f"""
        with features as (
            select
                sku,
                feature_date,
                {", ".join(FEATURE_COLUMNS)}
            from gold.gld_sku_features_daily
        ),
        target as (
            select
                f.sku,
                f.feature_date,
                coalesce(sum(t.qty_sold_1d), 0) as target_qty
            from features as f
            left join gold.gld_sku_features_daily as t
                on t.sku = f.sku
                and t.feature_date > f.feature_date
                and t.feature_date <= date_add('day', {HORIZON_DAYS}, f.feature_date)
            group by f.sku, f.feature_date
        )
        select
            f.sku,
            f.feature_date,
            {", ".join(f"f.{c}" for c in FEATURE_COLUMNS)},
            t.target_qty
        from features as f
        inner join target as t
            on t.sku = f.sku and t.feature_date = f.feature_date
        -- Последние HORIZON дней отбрасываем: у них окно целевой
        -- переменной ещё не закрылось, и ноль там означает «ещё не
        -- знаем», а не «не продавалось».
        where f.feature_date <= date_add(
            'day', -{HORIZON_DAYS},
            (select max(feature_date) from gold.gld_sku_features_daily)
        )
        order by f.feature_date
    """  # noqa: S608 — подставляются только константы модуля

    log.info("читаю обучающую выборку из Trino (горизонт %s дней)", HORIZON_DAYS)
    with trino_connection() as connection:
        cursor = connection.cursor()
        cursor.execute(query)
        rows = cursor.fetchall()
        columns = [d[0] for d in cursor.description]

    frame = pd.DataFrame(rows, columns=columns)
    log.info("получено %s строк", len(frame))
    return frame


def split_by_time(frame: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Split chronologically: train on the past, test on the future."""
    frame = frame.sort_values("feature_date").reset_index(drop=True)
    cutoff = int(len(frame) * (1 - TEST_FRACTION))
    return frame.iloc[:cutoff], frame.iloc[cutoff:]


def evaluate(model, frame: pd.DataFrame) -> dict[str, float]:
    predictions = model.predict(frame[FEATURE_COLUMNS])
    # Отрицательный спрос физически невозможен; обрезаем до нуля,
    # иначе метрика хвалит модель за отрицательные предсказания,
    # которые в сервинге всё равно будут обрезаны.
    predictions = np.clip(predictions, 0, None)
    actual = frame["target_qty"].astype(float)
    return {
        "mae": float(mean_absolute_error(actual, predictions)),
        "rmse": float(np.sqrt(mean_squared_error(actual, predictions))),
        "r2": float(r2_score(actual, predictions)),
        # Доля предсказаний, отклонившихся от факта не более чем на 20 %:
        # понятнее MAE для разговора про закупки.
        "within_20_percent": float(
            np.mean(np.abs(predictions - actual) <= 0.2 * np.maximum(actual, 1))
        ),
    }


def deployed_metric(client: MlflowClient, metric: str) -> float | None:
    """Return the metric of the model currently behind the alias."""
    try:
        version = client.get_model_version_by_alias(MODEL_NAME, MODEL_ALIAS)
    except Exception:  # noqa: BLE001 — модели может ещё не быть
        log.info("алиас %s:%s пока не существует", MODEL_NAME, MODEL_ALIAS)
        return None
    run = client.get_run(version.run_id)
    return run.data.metrics.get(metric)


def main() -> int:
    tracking_uri = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000")
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment(os.environ.get("MLFLOW_EXPERIMENT", "demand_forecast"))

    frame = load_training_frame()
    if len(frame) < MIN_TRAINING_ROWS:
        # Обучение на 50 строках даст модель, которая выглядит
        # работающей и врёт. Лучше явный отказ.
        log.error(
            "обучающих строк %s, минимум %s. Выполните seed и dbt build "
            "для профиля lake (make seed && make dbt-lake).",
            len(frame),
            MIN_TRAINING_ROWS,
        )
        return 1

    train_frame, test_frame = split_by_time(frame)
    log.info(
        "обучение: %s строк до %s, тест: %s строк от %s",
        len(train_frame),
        train_frame["feature_date"].max(),
        len(test_frame),
        test_frame["feature_date"].min(),
    )

    params = {
        "max_iter": int(os.environ.get("MAX_ITER", "300")),
        "learning_rate": float(os.environ.get("LEARNING_RATE", "0.08")),
        "max_depth": int(os.environ.get("MAX_DEPTH", "6")),
        "min_samples_leaf": int(os.environ.get("MIN_SAMPLES_LEAF", "20")),
        "l2_regularization": float(os.environ.get("L2_REGULARIZATION", "0.1")),
        "random_state": 42,
    }

    with mlflow.start_run() as run:
        mlflow.log_params(params)
        mlflow.log_param("horizon_days", HORIZON_DAYS)
        mlflow.log_param("features", ",".join(FEATURE_COLUMNS))
        mlflow.log_param("train_rows", len(train_frame))
        mlflow.log_param("test_rows", len(test_frame))
        mlflow.log_param("train_until", str(train_frame["feature_date"].max()))

        model = HistGradientBoostingRegressor(**params)
        model.fit(train_frame[FEATURE_COLUMNS], train_frame["target_qty"])

        train_metrics = evaluate(model, train_frame)
        test_metrics = evaluate(model, test_frame)
        for name, value in train_metrics.items():
            mlflow.log_metric(f"train_{name}", value)
        for name, value in test_metrics.items():
            mlflow.log_metric(name, value)

        log.info(
            "тест: MAE=%.3f RMSE=%.3f R2=%.3f",
            *(test_metrics["mae"], test_metrics["rmse"], test_metrics["r2"]),
        )

        # Пример входа сохраняется вместе с моделью: без него сервинг
        # узнаёт о несовпадении схемы только на первом запросе.
        mlflow.sklearn.log_model(
            model,
            name="model",
            input_example=test_frame[FEATURE_COLUMNS].head(3),
            registered_model_name=MODEL_NAME,
        )

        client = MlflowClient()
        versions = client.search_model_versions(f"name='{MODEL_NAME}'")
        new_version = max(versions, key=lambda v: int(v.version))

        incumbent = deployed_metric(client, "mae")
        if incumbent is None or test_metrics["mae"] < incumbent:
            client.set_registered_model_alias(MODEL_NAME, MODEL_ALIAS, new_version.version)
            log.info(
                "версия %s получила алиас %s (MAE %.3f против %s)",
                new_version.version,
                MODEL_ALIAS,
                test_metrics["mae"],
                "—" if incumbent is None else f"{incumbent:.3f}",
            )
            mlflow.set_tag("promoted", "true")
        else:
            # Модель зарегистрирована, но не продвинута: её можно
            # сравнить в MLflow, а сервинг продолжает отдавать прежнюю.
            log.warning(
                "версия %s НЕ продвинута: MAE %.3f хуже развёрнутой %.3f",
                new_version.version,
                test_metrics["mae"],
                incumbent,
            )
            mlflow.set_tag("promoted", "false")

        log.info("run_id=%s", run.info.run_id)

    return 0


if __name__ == "__main__":
    sys.exit(main())
