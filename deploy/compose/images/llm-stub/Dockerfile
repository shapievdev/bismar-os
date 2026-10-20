# syntax=docker/dockerfile:1.19
# Детерминированная заглушка LLM.
#
# Отдельный образ, а не общий python-ml: здесь нужен torch
# (~900 МБ в слоях), и тянуть его в образы seed-скрипта и индексатора
# базы знаний незачем.
ARG PYTHON_VERSION=3.12-slim-bookworm
FROM python:${PYTHON_VERSION}

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY ml/llm_stub/requirements.txt /tmp/requirements.txt

# torch берётся из CPU-индекса PyPI: обычный пакет тянет CUDA-зависимости
# на ~2 ГБ, которые здесь не используются никогда — профиль gpu поднимает
# vLLM, а не заглушку.
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install --no-cache-dir \
        --extra-index-url https://download.pytorch.org/whl/cpu \
        -r /tmp/requirements.txt

WORKDIR /app
COPY ml/llm_stub /app/ml/llm_stub

ENV PYTHONPATH=/app \
    PYTHONUNBUFFERED=1 \
    HF_HOME=/models

EXPOSE 8000

# Один воркер: модель эмбеддингов занимает ~120 МБ, и каждый воркер
# загрузил бы свою копию.
CMD ["uvicorn", "ml.llm_stub.app:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
