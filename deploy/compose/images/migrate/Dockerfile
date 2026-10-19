# syntax=docker/dockerfile:1.19
# Образ для одноразовых задач: миграции goose, регистрация схем, bootstrap.
# goose не тянется в основной go-модуль — здесь он ставится отдельно,
# чтобы драйверы mysql/sqlite не попадали в граф зависимостей сервисов.
ARG GO_VERSION=1.26.2-alpine
FROM golang:${GO_VERSION} AS build

ARG GOOSE_VERSION=v3.29.0
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    GOBIN=/out go install github.com/pressly/goose/v3/cmd/goose@${GOOSE_VERSION}

FROM alpine:3.22

RUN apk add --no-cache bash curl jq postgresql17-client protobuf

COPY --from=build /out/goose /usr/local/bin/goose
COPY services/migrations /migrations

WORKDIR /
ENTRYPOINT ["goose"]
