# syntax=docker/dockerfile:1.19
# Общий образ для Python-инструментов: seed, индексатор знаний,
# проверка контрактов, LLM-заглушка, обучение прогноза спроса.
ARG PYTHON_VERSION=3.12-slim-bookworm
FROM python:${PYTHON_VERSION}

# gettext-base нужен для envsubst: feature_store.yaml собирается
# из шаблона при старте, потому что в нём пароль Valkey.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential curl ca-certificates gettext-base \
    && rm -rf /var/lib/apt/lists/*

COPY ml/requirements.txt /tmp/requirements.txt
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install --no-cache-dir -r /tmp/requirements.txt

WORKDIR /app
COPY ml/ /app/ml/
# Скрипты рендеринга и материализации лежат рядом с кодом: один образ
# обслуживает сервинг, обучение и материализацию признаков.
COPY scripts/feast-render.sh scripts/feast-materialize.sh /app/scripts/
COPY scripts/check_contracts.py /app/scripts/
RUN chmod +x /app/scripts/*.sh
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1

CMD ["python", "-c", "print('bismar python-ml image')"]
