# syntax=docker/dockerfile:1.19
# Spark с Iceberg-runtime.
#
# Версия Spark — 4.1.3, а не 4.2/4.3: Iceberg 1.12.0 публикует runtime
# максимум как iceberg-spark-runtime-4.1_2.13 (VERSIONS.md, решение №3).
ARG SPARK_VERSION=4.1.3-scala2.13-java17-python3-ubuntu
FROM apache/spark:${SPARK_VERSION}

USER root

ARG ICEBERG_VERSION=1.12.0
ARG SPARK_MAJOR=4.1
ARG SCALA_VERSION=2.13
ARG POSTGRES_JDBC_VERSION=42.7.14

# Jar-ы кладутся в jars/, а не подключаются через --packages:
# --packages тянет их из интернета при КАЖДОМ запуске джобы, и в закрытом
# контуре это просто не работает.
RUN set -eux; \
    M=https://repo1.maven.org/maven2; \
    curl -fsSL -o /opt/spark/jars/iceberg-spark-runtime.jar \
      "$M/org/apache/iceberg/iceberg-spark-runtime-${SPARK_MAJOR}_${SCALA_VERSION}/${ICEBERG_VERSION}/iceberg-spark-runtime-${SPARK_MAJOR}_${SCALA_VERSION}-${ICEBERG_VERSION}.jar"; \
    # Бандл AWS нужен для S3FileIO: без него Iceberg не умеет писать в S3.
    curl -fsSL -o /opt/spark/jars/iceberg-aws-bundle.jar \
      "$M/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar"; \
    # JDBC-драйвер Postgres: нужен джобе загрузки витрин в Cloudberry
    # (профиль mpp) — Cloudberry совместим с Postgres по протоколу.
    curl -fsSL -o /opt/spark/jars/postgresql.jar \
      "$M/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar"

COPY deploy/compose/conf/spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

# curl нужен healthcheck-у; в образе apache/spark его нет.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

USER spark
