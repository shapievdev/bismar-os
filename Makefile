#######################################################################
# BISMAR AI OS — точка входа в локальное окружение
#######################################################################
SHELL := /usr/bin/env bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

.PHONY: start
start: ## Запустить веб-демо одной командой без Docker (остановка: Ctrl+C)
	@command -v node >/dev/null || { echo "ОШИБКА: установите Node.js 22+ и npm"; exit 1; }
	@node scripts/demo/start.mjs

ROOT        := $(shell cd "$(dir $(lastword $(MAKEFILE_LIST)))" && pwd)
COMPOSE_DIR := $(ROOT)/deploy/compose
COMPOSE     := docker compose --project-directory $(COMPOSE_DIR) -f $(COMPOSE_DIR)/docker-compose.yml
ENV_FILE    := $(ROOT)/.env

export ROOT

ifneq (,$(wildcard $(ENV_FILE)))
include $(ENV_FILE)
export
endif

PROFILES := core stream lake ai gpu governance mpp ydb

#######################################################################
# help
#######################################################################
.PHONY: help
help: ## Показать список целей
	@echo ""
	@echo "  BISMAR AI OS — локальное окружение"
	@echo ""
	@echo "  Быстрый старт:"
	@echo "    make start   (веб-демо без Docker)"
	@echo "    cp .env.example .env && make up-core && make seed && make smoke-core"
	@echo ""
	@grep -hE '^[a-zA-Z0-9_%-]+:.*?## .*$$' $(MAKEFILE_LIST) \
	  | sort \
	  | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-22s\033[0m %s\n", $$1, $$2}'
	@echo ""
	@echo "  Профили compose: $(PROFILES)"
	@echo ""

.PHONY: check-env
check-env:
	@test -f $(ENV_FILE) || { echo "ОШИБКА: нет .env. Выполните: cp .env.example .env"; exit 1; }
	@command -v docker >/dev/null || { echo "ОШИБКА: не найден docker"; exit 1; }
	@docker compose version >/dev/null 2>&1 || { echo "ОШИБКА: нужен docker compose v2"; exit 1; }

#######################################################################
# up / down
#######################################################################
.PHONY: up-core up-stream up-lake up-ai up-gpu up-governance up-mpp up-ydb up-all
up-core: check-env ## Поднять профиль core (ядро: БД, Kafka, ClickHouse, Keycloak, сервисы, Temporal, Cube, web, observability)
	$(COMPOSE) --profile core up -d --build
	@$(ROOT)/scripts/wait-healthy.sh core

up-stream: check-env ## Поднять профиль stream (Flink + джобы)
	$(COMPOSE) --profile core --profile stream up -d --build
	@$(ROOT)/scripts/wait-healthy.sh stream
	@$(ROOT)/scripts/flink-submit.sh all

up-lake: check-env ## Поднять профиль lake (Lakekeeper, Trino, Spark, Dagster)
	$(COMPOSE) --profile core --profile stream --profile lake up -d --build
	@$(ROOT)/scripts/wait-healthy.sh lake

up-ai: check-env ## Поднять профиль ai (LiteLLM, Qdrant, MLflow, Feast, ai-directors-svc)
	$(COMPOSE) --profile core --profile ai up -d --build
	@$(ROOT)/scripts/wait-healthy.sh ai
	@$(MAKE) index-knowledge

up-gpu: check-env ## Поднять профиль gpu (vLLM, нужен NVIDIA GPU)
	$(COMPOSE) --profile core --profile ai --profile gpu up -d --build
	@$(ROOT)/scripts/wait-healthy.sh gpu

up-governance: check-env ## Поднять профиль governance (OpenMetadata, домены, контракты)
	$(COMPOSE) --profile core --profile governance up -d --build
	@$(ROOT)/scripts/wait-healthy.sh governance
	@echo ""
	@echo "Каталог поднят. Метаданные собираются отдельной командой:"
	@echo "  make ingest-metadata   (после make seed и make dbt-build)"
	@echo "Сбор не входит в up-governance осознанно: до наполнения данных"
	@echo "в каталог приедет пустая схема без строк и без lineage."

up-mpp: check-env ## Поднять профиль mpp (Apache Cloudberry, нужна локальная сборка)
	@$(ROOT)/scripts/cloudberry-build.sh
	$(COMPOSE) --profile core --profile mpp up -d --build
	@$(ROOT)/scripts/wait-healthy.sh mpp

up-ydb: check-env ## Поднять профиль ydb (YDB + stock-svc на YDB)
	STOCK_LEDGER_BACKEND=ydb $(COMPOSE) --profile core --profile ydb up -d --build
	@$(ROOT)/scripts/wait-healthy.sh ydb

up-all: check-env ## Поднять всё, кроме gpu и mpp (нужно ~28 ГБ RAM)
	$(COMPOSE) $(foreach p,core stream lake ai governance ydb,--profile $(p)) up -d --build
	@$(ROOT)/scripts/wait-healthy.sh all

.PHONY: down clean ps logs
down: check-env ## Остановить всё (данные сохраняются)
	$(COMPOSE) $(foreach p,$(PROFILES),--profile $(p)) down --remove-orphans

clean: check-env ## Остановить всё и удалить тома и образы сборки
	$(COMPOSE) $(foreach p,$(PROFILES),--profile $(p)) down -v --remove-orphans --rmi local
	rm -rf $(ROOT)/.cache

ps: check-env ## Показать статус контейнеров
	$(COMPOSE) $(foreach p,$(PROFILES),--profile $(p)) ps

logs: check-env ## Логи (SVC=orders-svc make logs)
	$(COMPOSE) logs -f --tail=200 $(SVC)

.PHONY: rebuild-citus
rebuild-citus: check-env ## Пересобрать образ Citus (после смены CITUS_VERSION)
	$(COMPOSE) build --no-cache citus-coordinator
	$(COMPOSE) --profile core up -d citus-coordinator citus-worker-1

#######################################################################
# данные
#######################################################################
.PHONY: migrate seed seed-glitchtip load index-knowledge break-data restore-data dbt-build
.PHONY: check-contracts ingest-metadata
.PHONY: feast-materialize train-forecast schedule-resume schedule-pause daily-summary
migrate: check-env ## Накатить миграции goose на Citus
	$(ROOT)/scripts/migrate.sh up

seed: check-env ## Сгенерировать демо-данные (1000 товаров, 200 клиентов, 3 склада, 2 года заказов)
	$(ROOT)/scripts/seed.sh

seed-glitchtip: check-env ## Создать организацию/проект в GlitchTip и вывести DSN
	$(ROOT)/scripts/seed-glitchtip.sh

load: check-env ## Генератор заказов: make load LOADGEN_RPS=10 LOADGEN_SCENARIO=stock-drop
	$(COMPOSE) run --rm -e LOADGEN_RPS=$(LOADGEN_RPS) -e LOADGEN_DURATION=$(LOADGEN_DURATION) \
	  -e LOADGEN_SCENARIO=$(LOADGEN_SCENARIO) loadgen

index-knowledge: check-env ## Проиндексировать docs/knowledge в Qdrant
	$(COMPOSE) run --rm knowledge-indexer

feast-materialize: check-env ## Материализовать признаки из gold-слоя в online store (нужен профиль lake)
	$(COMPOSE) run --rm feast-materialize

train-forecast: check-env ## Обучить модель прогноза спроса и зарегистрировать её в MLflow
	$(COMPOSE) run --rm forecast-train

schedule-resume: check-env ## Включить расписание утренней сводки директоров
	$(COMPOSE) run --rm --entrypoint temporal temporal-schedules \
	  --address $${TEMPORAL_ADDRESS:-temporal:7233} --namespace $${TEMPORAL_NAMESPACE:-bismar} \
	  schedule unpause --schedule-id daily-director-summary --reason "включено вручную"

schedule-pause: check-env ## Остановить расписание утренней сводки
	$(COMPOSE) run --rm --entrypoint temporal temporal-schedules \
	  --address $${TEMPORAL_ADDRESS:-temporal:7233} --namespace $${TEMPORAL_NAMESPACE:-bismar} \
	  schedule pause --schedule-id daily-director-summary --reason "остановлено вручную"

daily-summary: check-env ## Сформировать сводки директоров прямо сейчас (не дожидаясь расписания)
	$(COMPOSE) run --rm --entrypoint temporal temporal-schedules \
	  --address $${TEMPORAL_ADDRESS:-temporal:7233} --namespace $${TEMPORAL_NAMESPACE:-bismar} \
	  schedule trigger --schedule-id daily-director-summary

break-data: check-env ## Испортить данные, чтобы проверить срабатывание контрактов, dbt-тестов и алертов
	$(ROOT)/scripts/break-data.sh

restore-data: check-env ## Вернуть данные, испорченные break-data
	$(ROOT)/scripts/break-data.sh --restore

check-contracts: check-env ## Проверить контракты данных ODCS и сверки между хранилищами
	$(COMPOSE) run --rm contracts-check

ingest-metadata: check-env ## Собрать метаданные в OpenMetadata (INGEST_SOURCES="dbt trino" — точечно)
	$(COMPOSE) run --rm openmetadata-ingest

dbt-build: check-env ## dbt build по обоим targets (clickhouse, trino)
	$(ROOT)/scripts/dbt-build.sh all

#######################################################################
# smoke
#######################################################################
.PHONY: bench-ledger
bench-ledger: check-env ## Бенчмарк журнала движений: Postgres против YDB
	$(ROOT)/scripts/bench-ledger.sh

.PHONY: smoke-core smoke-stream smoke-lake smoke-ydb smoke-mpp smoke-ai smoke-governance smoke-k8s smoke-all
smoke-core: check-env ## Smoke-тест этапа 1
	$(ROOT)/scripts/smoke/core.sh

smoke-stream: check-env ## Smoke-тест этапа 2
	$(ROOT)/scripts/smoke/stream.sh

smoke-lake: check-env ## Smoke-тест этапа 3
	$(ROOT)/scripts/smoke/lake.sh

smoke-ydb: check-env ## Smoke-тест YDB-бэкенда stock-svc
	$(ROOT)/scripts/smoke/ydb.sh

smoke-mpp: check-env ## Smoke-тест Cloudberry (сверка витрины с Trino)
	$(ROOT)/scripts/smoke/mpp.sh

smoke-ai: check-env ## Smoke-тест этапа 5
	$(ROOT)/scripts/smoke/ai.sh

smoke-governance: check-env ## Smoke-тест этапа 6
	$(ROOT)/scripts/smoke/governance.sh

smoke-k8s: ## Smoke-тест этапа 7
	$(ROOT)/scripts/smoke/k8s.sh

smoke-all: check-env ## Сквозной сценарий из раздела 7 ТЗ
	$(ROOT)/scripts/smoke/all.sh

#######################################################################
# k8s
#######################################################################
.PHONY: k8s-up k8s-down vault-seed
k8s-up: ## kind-кластер + Istio + Argo CD + Vault + app-of-apps
	$(ROOT)/scripts/k8s-up.sh

k8s-down: ## Удалить kind-кластер (профиль compose не затрагивается)
	$(ROOT)/scripts/k8s-down.sh

vault-seed: ## Залить секреты из .env в Vault (входит в k8s-up)
	$(ROOT)/scripts/vault-seed.sh

#######################################################################
# lint / test
#######################################################################
.PHONY: lint lint-repo lint-go lint-proto lint-kotlin lint-python lint-ts lint-tf lint-dbt
lint: lint-repo lint-go lint-proto lint-kotlin lint-python lint-ts lint-tf lint-dbt ## Все линтеры
	@echo "✔ lint пройден"

lint-repo: ## Проверки репозитория: запрет latest, запрет секретов в манифестах
	$(ROOT)/scripts/lint-repo.sh

lint-go: ## go vet + gofmt + golangci-lint (если установлен)
	cd $(ROOT)/services && test -z "$$(gofmt -l . | tee /dev/stderr)"
	cd $(ROOT)/services && go vet ./...
	cd $(ROOT)/services && command -v golangci-lint >/dev/null && golangci-lint run ./... || \
	  echo "  (golangci-lint не установлен — пропущено)"

lint-proto: ## buf lint + buf breaking
	cd $(ROOT)/proto && $(ROOT)/scripts/buf.sh lint
	cd $(ROOT)/proto && $(ROOT)/scripts/buf.sh breaking --against '.git#subdir=proto' || \
	  echo "  (нет базовой ревизии для buf breaking — пропущено)"

lint-kotlin: ## ktlint + компиляция Flink-джоб (JDK не обязателен — есть контейнер)
	$(ROOT)/scripts/gradle.sh check

lint-python: ## ruff по ml/ и data/
	$(ROOT)/scripts/lint-python.sh

lint-ts: ## tsc + eslint в web/
	cd $(ROOT)/web && npm ci --no-audit --no-fund && npm run lint && npm run typecheck

lint-tf: ## terraform fmt -check + validate
	$(ROOT)/scripts/lint-terraform.sh

lint-dbt: ## dbt parse по обоим targets
	$(ROOT)/scripts/lint-dbt.sh

.PHONY: test test-go test-kotlin test-python test-ts
test: test-go test-kotlin test-python test-ts ## Юнит-тесты всех языков
	@echo "✔ test пройден"

test-go:
	cd $(ROOT)/services && go test ./... -count=1

test-kotlin:
	$(ROOT)/scripts/gradle.sh test

test-python:
	$(ROOT)/scripts/test-python.sh

test-ts:
	cd $(ROOT)/web && npm run test --if-present

.PHONY: generate
generate: ## Сгенерировать Go/TS/Kotlin-код из proto
	cd $(ROOT)/proto && $(ROOT)/scripts/buf.sh generate

.PHONY: images
images: check-env ## Собрать все образы сервисов
	$(COMPOSE) $(foreach p,$(PROFILES),--profile $(p)) build
