# syntax=docker/dockerfile:1.19
# Образ одного Go-сервиса. Какой именно — задаётся build-arg SERVICE.
ARG GO_VERSION=1.26.2-alpine
FROM golang:${GO_VERSION} AS build

WORKDIR /src

# Отдельный слой под зависимости: правка кода не инвалидирует кеш модулей.
COPY services/go.mod services/go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY services/ ./

ARG SERVICE
ARG VERSION=dev
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    test -n "${SERVICE}" || { echo "build-arg SERVICE обязателен"; exit 1; }; \
    CGO_ENABLED=0 go build -trimpath \
      -ldflags "-s -w -X main.version=${VERSION}" \
      -o /out/app ./${SERVICE}/cmd && \
    CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" \
      -o /out/healthcheck ./healthcheck

# Рантайм: статические бинарники, пустой образ.
# Сертификаты нужны для OIDC-дискавери и исходящего HTTPS.
FROM gcr.io/distroless/static-debian12:nonroot

WORKDIR /app
COPY --from=build /out/app /app/app
COPY --from=build /out/healthcheck /app/healthcheck

USER nonroot:nonroot
ENTRYPOINT ["/app/app"]
