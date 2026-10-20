"""Serve demand forecasts: features from Feast online store, model from MLflow.

The forecast_demand tool of the AI directors calls this. Two properties
it must have, because an agent cites its output as a number:

1. The features come from the Feast online store — the same definitions
   training used. Recomputing them here from SQL would make the forecast
   depend on which of the two implementations drifted.
2. When a feature or the model is missing, the answer is an explicit
   failure, never a plausible number. A fabricated forecast reaching a
   purchasing decision is worse than no forecast, and unlike a missing
   one it is invisible.
"""

from __future__ import annotations

import logging
import os
import threading
from typing import Any

import mlflow
import numpy as np
import pandas as pd
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("demand-forecast-serve")

MODEL_NAME = os.environ.get("MODEL_NAME", "demand_forecast")
MODEL_ALIAS = os.environ.get("MODEL_ALIAS", "production")
TRAINING_HORIZON_DAYS = int(os.environ.get("FORECAST_HORIZON_DAYS", "14"))
FEAST_REPO_PATH = os.environ.get("FEAST_REPO_PATH", "/app/feature_repo")

# Признаки в том же порядке, в котором обучалась модель. Порядок берётся
# из одного места с train.py: перестановка колонок не вызывает ошибку,
# она тихо меняет прогноз.
FEATURE_COLUMNS = [
    "qty_sold_1d",
    "qty_sold_7d",
    "qty_sold_30d",
    "avg_daily_qty_7d",
    "avg_daily_qty_30d",
    "days_with_sales_30d",
    "sales_day_share_30d",
]
FEATURE_REFS = [f"sku_features:{name}" for name in FEATURE_COLUMNS]

app = FastAPI(
    title="BISMAR demand forecast",
    description="Прогноз спроса по артикулу. Признаки — Feast, модель — MLflow.",
)

# Модель и feature store загружаются лениво и под локом: контейнер должен
# подниматься и отвечать на /health даже когда модель ещё не обучена,
# иначе compose не стартует до первого обучения, а обучение требует
# поднятого стека.
_lock = threading.Lock()
_model: Any = None
_model_version: str | None = None
_store: Any = None


def feature_store() -> Any:
    global _store
    with _lock:
        if _store is None:
            # Импорт внутри функции: feast тянет тяжёлые зависимости,
            # и падение его импорта не должно мешать /health.
            from feast import FeatureStore

            _store = FeatureStore(repo_path=FEAST_REPO_PATH)
            log.info("feature store загружен из %s", FEAST_REPO_PATH)
    return _store


def load_model() -> tuple[Any, str]:
    global _model, _model_version
    with _lock:
        if _model is None:
            mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
            uri = f"models:/{MODEL_NAME}@{MODEL_ALIAS}"
            log.info("загружаю модель %s", uri)
            _model = mlflow.sklearn.load_model(uri)
            from mlflow.tracking import MlflowClient

            version = MlflowClient().get_model_version_by_alias(MODEL_NAME, MODEL_ALIAS)
            _model_version = version.version
            log.info("модель %s версия %s загружена", MODEL_NAME, _model_version)
    return _model, _model_version or "unknown"


class ForecastRequest(BaseModel):
    sku: str = Field(..., description="Артикул, например SKU-000123.")
    horizon_days: int = Field(
        TRAINING_HORIZON_DAYS,
        ge=1,
        le=90,
        description="Горизонт прогноза в днях.",
    )


class ForecastResponse(BaseModel):
    sku: str
    horizon_days: int
    forecast_qty: float
    daily_qty: float
    model_name: str
    model_version: str
    # Признаки возвращаются вместе с прогнозом: это то, по чему человек
    # может проверить, почему цифра такая, не заходя в MLflow.
    features: dict[str, float]
    scaled_from_horizon: int
    note: str = ""


@app.get("/health")
def health() -> dict[str, str]:
    """Liveness only: the process is up.

    Deliberately not touching MLflow or Feast — compose uses this to
    decide the container is alive, and a container that restarts because
    the model has not been trained yet could never be used to train it.
    """
    return {"status": "ok"}


@app.get("/ready")
def ready() -> dict[str, Any]:
    """Readiness: the model and the online store actually answer."""
    problems: list[str] = []
    version = "unknown"
    try:
        _, version = load_model()
    except Exception as error:  # noqa: BLE001
        problems.append(f"модель недоступна: {error}")
    try:
        feature_store()
    except Exception as error:  # noqa: BLE001
        problems.append(f"feature store недоступен: {error}")

    if problems:
        raise HTTPException(status_code=503, detail=problems)
    return {"status": "ready", "model": MODEL_NAME, "version": version}


@app.post("/predict", response_model=ForecastResponse)
def predict(request: ForecastRequest) -> ForecastResponse:
    sku = request.sku.strip().upper()
    if not sku:
        raise HTTPException(status_code=400, detail="не указан артикул")

    try:
        store = feature_store()
        vectors = store.get_online_features(
            features=FEATURE_REFS,
            entity_rows=[{"sku": sku}],
        ).to_dict()
    except Exception as error:
        log.warning("не удалось получить признаки по %s: %s", sku, error)
        raise HTTPException(
            status_code=503,
            detail=(
                f"признаки по {sku} недоступны: {error}. "
                "Проверьте, что выполнена материализация "
                "(make feast-materialize)."
            ),
        ) from error

    missing = [
        name for name in FEATURE_COLUMNS if not vectors.get(name) or vectors[name][0] is None
    ]
    if missing:
        # Подстановка нулей дала бы прогноз «спроса нет» для любого
        # неизвестного артикула — ровно та ошибка, которая выглядит
        # как ответ.
        raise HTTPException(
            status_code=404,
            detail=(
                f"по {sku} нет признаков: {', '.join(missing)}. "
                "Либо артикул не продавался последние 14 дней, либо "
                "материализация не выполнена."
            ),
        )

    features = {name: float(vectors[name][0]) for name in FEATURE_COLUMNS}

    try:
        model, version = load_model()
    except Exception as error:
        raise HTTPException(
            status_code=503,
            detail=(
                f"модель {MODEL_NAME}@{MODEL_ALIAS} не загружена: {error}. "
                "Выполните make train-forecast."
            ),
        ) from error

    frame = pd.DataFrame([features], columns=FEATURE_COLUMNS)
    prediction = float(np.clip(model.predict(frame)[0], 0, None))

    # Модель обучена на фиксированном горизонте. Другой горизонт
    # пересчитывается линейно, и об этом сказано в ответе: выдать
    # прогноз на 60 дней как результат модели, обученной на 14,
    # означало бы приписать модели точность, которой у неё нет.
    note = ""
    daily = prediction / TRAINING_HORIZON_DAYS
    if request.horizon_days != TRAINING_HORIZON_DAYS:
        prediction = daily * request.horizon_days
        note = (
            f"Модель обучена на горизонт {TRAINING_HORIZON_DAYS} дней; "
            f"значение на {request.horizon_days} дней получено линейным "
            "масштабированием и не учитывает сезонность."
        )

    return ForecastResponse(
        sku=sku,
        horizon_days=request.horizon_days,
        forecast_qty=round(prediction, 2),
        daily_qty=round(daily, 3),
        model_name=MODEL_NAME,
        model_version=version,
        features=features,
        scaled_from_horizon=TRAINING_HORIZON_DAYS,
        note=note,
    )
