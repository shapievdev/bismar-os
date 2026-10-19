# Образ PostgreSQL + Citus.
#
# Почему собираем сами, а не берём citusdata/citus:
#   готовый образ публикуется ТОЛЬКО под linux/amd64 (проверено 19.10.2026),
#   а окружение должно работать и на macOS arm64 (правило 4 ТЗ).
#
# Берём официальный образ postgres и официальный apt-репозиторий Citus.
# На arm64 в репозитории Citus максимум версия 13.4 — она и стоит по умолчанию,
# чтобы окружение было идентичным на обеих архитектурах.
# Подробности: VERSIONS.md, решение №4.
ARG POSTGRES_VERSION=17.11-bookworm
FROM postgres:${POSTGRES_VERSION}

ARG CITUS_VERSION=13.4
ARG PG_MAJOR_FALLBACK=17

# shellcheck disable=SC2086
RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
        ca-certificates curl gnupg lsb-release; \
    curl -fsSL https://repos.citusdata.com/community/gpgkey \
        | gpg --dearmor -o /usr/share/keyrings/citusdata.gpg; \
    codename="$(lsb_release -cs)"; \
    echo "deb [signed-by=/usr/share/keyrings/citusdata.gpg] https://repos.citusdata.com/community/debian/ ${codename} main" \
        > /etc/apt/sources.list.d/citusdata.list; \
    apt-get update; \
    pg_major="${PG_MAJOR:-${PG_MAJOR_FALLBACK}}"; \
    pkg="postgresql-${pg_major}-citus-${CITUS_VERSION}"; \
    if ! apt-get install -y --no-install-recommends "${pkg}"; then \
        echo "ОШИБКА: пакет ${pkg} недоступен для $(dpkg --print-architecture)." >&2; \
        echo "На arm64 доступна только версия Citus 13.4 — выставьте CITUS_VERSION=13.4." >&2; \
        apt-cache search "postgresql-${pg_major}-citus" >&2 || true; \
        exit 1; \
    fi; \
    apt-get purge -y --auto-remove curl gnupg lsb-release; \
    rm -rf /var/lib/apt/lists/*

# shared_preload_libraries обязателен для Citus; wal_level=logical — для Debezium.
COPY conf/citus/postgresql.conf /etc/postgresql/postgresql.conf
COPY conf/citus/init/ /docker-entrypoint-initdb.d/

CMD ["postgres", "-c", "config_file=/etc/postgresql/postgresql.conf"]
