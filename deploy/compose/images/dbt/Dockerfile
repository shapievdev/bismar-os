# syntax=docker/dockerfile:1.19
# dbt с адаптерами ClickHouse и Trino.
# Python 3.12, а не 3.13+: dbt-clickhouse 1.10.3 собирается под 3.9–3.12.
ARG PYTHON_VERSION=3.12-slim-bookworm
FROM python:${PYTHON_VERSION}

RUN apt-get update \
    && apt-get install -y --no-install-recommends git ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

COPY data/dbt/requirements.txt /tmp/requirements.txt
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install --no-cache-dir -r /tmp/requirements.txt

WORKDIR /dbt
ENV DBT_PROFILES_DIR=/dbt \
    DBT_SEND_ANONYMOUS_USAGE_STATS=False

ENTRYPOINT ["dbt"]
