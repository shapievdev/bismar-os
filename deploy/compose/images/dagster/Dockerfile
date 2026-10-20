# syntax=docker/dockerfile:1.19
# Dagster с dbt, Trino, ClickHouse и Feast.
#
# Python 3.12, а не 3.13+: dbt-clickhouse 1.10.3 собирается под 3.9–3.12,
# и Dagster живёт в одном окружении с dbt, потому что dagster-dbt
# вызывает dbt в процессе, а не как внешний бинарник.
ARG PYTHON_VERSION=3.12-slim-bookworm
FROM python:${PYTHON_VERSION}

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        git curl ca-certificates build-essential \
        openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

# JDK нужен spark-submit, который Dagster вызывает для джобы обслуживания
# Iceberg: процедуры rewrite_data_files и expire_snapshots вызываются
# только из Spark.
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-arm64

COPY data/orchestration/requirements.txt /tmp/requirements.txt
COPY data/dbt/requirements.txt /tmp/dbt-requirements.txt

RUN --mount=type=cache,target=/root/.cache/pip \
    pip install --no-cache-dir -r /tmp/dbt-requirements.txt \
    && pip install --no-cache-dir -r /tmp/requirements.txt

WORKDIR /opt/dagster/app
ENV DAGSTER_HOME=/opt/dagster/home \
    PYTHONPATH=/opt/dagster/app \
    PYTHONUNBUFFERED=1

COPY deploy/compose/conf/dagster/dagster.yaml /opt/dagster/home/dagster.yaml
COPY deploy/compose/conf/dagster/workspace.yaml /opt/dagster/home/workspace.yaml

EXPOSE 3000

# dagster dev поднимает и webserver, и daemon одним процессом: для
# локального окружения это на один контейнер меньше, а расписания
# и сенсоры работают так же.
CMD ["dagster", "dev", "--host", "0.0.0.0", "--port", "3000", \
     "--workspace", "/opt/dagster/home/workspace.yaml"]
