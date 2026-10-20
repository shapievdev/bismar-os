# syntax=docker/dockerfile:1.19
# Apache Cloudberry (incubating), single-node.
#
# Собирается из исходников, потому что готового образа СЕРВЕРА не существует:
# в репозитории apache/incubator-cloudberry на Docker Hub лежат только
# cbdb-build-* и cbdb-test-* — окружения для сборки.
#
# Базовый образ — официальное окружение сборки проекта: в нём уже стоят
# все зависимости (bison, flex, xerces, zstd, apr), подбирать которые
# вручную заняло бы больше времени, чем сама сборка.
FROM apache/incubator-cloudberry:cbdb-build-rocky9-latest AS build

ARG CLOUDBERRY_VERSION=2.1.0-incubating

USER root

RUN set -eux; \
    mkdir -p /src; \
    cd /src; \
    # Исходники берутся с официального зеркала релизов Apache,
    # а не из git: релизный архив — это то, что проголосовано
    # сообществом, в отличие от произвольного коммита.
    curl -fsSL -o cloudberry.tar.gz \
      "https://downloads.apache.org/cloudberry/${CLOUDBERRY_VERSION}/apache-cloudberry-${CLOUDBERRY_VERSION}-src.tar.gz" \
      || curl -fsSL -o cloudberry.tar.gz \
      "https://archive.apache.org/dist/cloudberry/${CLOUDBERRY_VERSION}/apache-cloudberry-${CLOUDBERRY_VERSION}-src.tar.gz"; \
    tar xzf cloudberry.tar.gz --strip-components=1; \
    rm cloudberry.tar.gz

WORKDIR /src

# Сборка без ORCA: оптимизатор ORCA добавляет к сборке около 20 минут
# и нужен для сложных планов, которых в демо-сценарии нет. Планировщик
# Postgres справляется с загрузкой витрин и сверкой агрегатов.
RUN set -eux; \
    ./configure \
      --prefix=/usr/local/cloudberry \
      --disable-orca \
      --enable-mapreduce \
      --with-python \
      --with-libxml \
      --with-zstd \
      --without-perl; \
    make -j"$(nproc)" -s; \
    make install

# ---------------------------------------------------------------- runtime
FROM rockylinux:9

RUN set -eux; \
    dnf install -y --setopt=install_weak_deps=False \
      openssh-server openssh-clients \
      python3 python3-pyyaml \
      libxml2 zstd apr apr-util \
      iproute procps-ng less sudo \
      postgresql-contrib; \
    dnf clean all; \
    rm -rf /var/cache/dnf

COPY --from=build /usr/local/cloudberry /usr/local/cloudberry

# Greenplum-производные требуют собственного пользователя и SSH даже
# в single-node: утилиты gpinitsystem и gpstart общаются с сегментами
# через ssh, в том числе с localhost.
RUN set -eux; \
    groupadd -r gpadmin; \
    useradd -m -g gpadmin -s /bin/bash gpadmin; \
    echo 'gpadmin ALL=(ALL) NOPASSWD:ALL' > /etc/sudoers.d/gpadmin; \
    mkdir -p /data/master /data/primary; \
    chown -R gpadmin:gpadmin /data /usr/local/cloudberry; \
    ssh-keygen -A

COPY --chown=gpadmin:gpadmin entrypoint.sh /usr/local/bin/entrypoint.sh
COPY --chown=gpadmin:gpadmin gpinitsystem_config /home/gpadmin/gpinitsystem_config
RUN chmod +x /usr/local/bin/entrypoint.sh

ENV GPHOME=/usr/local/cloudberry \
    MASTER_DATA_DIRECTORY=/data/master/gpseg-1 \
    PATH=/usr/local/cloudberry/bin:$PATH \
    LD_LIBRARY_PATH=/usr/local/cloudberry/lib

EXPOSE 5432

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
