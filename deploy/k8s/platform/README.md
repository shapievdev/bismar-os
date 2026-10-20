# Платформенные компоненты: прод-путь

Манифесты в этом каталоге **локально не применяются**. Они лежат в репозитории
как рабочий путь для облачного кластера, а в локальном k8s-режиме stateful-часть
берётся из compose — узлы kind подключаются к его docker-сети.

## Почему локально не применяются

Поднять Kafka (Strimzi, минимум 3 брокера), Citus (координатор + воркеры),
ClickHouse (Altinity) и Temporal внутри kind на ноутбуке — это те же компоненты
второй раз, но с другими данными. Сравнивать поведение compose-режима
и k8s-режима стало бы бессмысленно: расхождение означало бы «разные данные»,
а не «разная конфигурация».

Поэтому граница проведена так:

| Что | Локально (kind) | В облаке |
|---|---|---|
| Go-сервисы | в k8s, чарт `go-service` | в k8s, тот же чарт |
| Istio, Argo CD, Vault | в k8s, terraform | в k8s, terraform |
| Kafka | контейнер compose | Strimzi (`strimzi/`) или Managed Service |
| PostgreSQL + Citus | контейнер compose | `citus/` или Managed Service |
| ClickHouse | контейнер compose | Altinity Operator (`clickhouse/`) |
| Flink | контейнер compose | Flink Kubernetes Operator (`flink/`) |
| Temporal | контейнер compose | Helm-чарт (`temporal/`) |

Это **честная заглушка**, а не упрощение по невнимательности: она названа
в README корня (раздел «Честные заглушки») и здесь.

## Версии

Все версии проверены 20.10.2026 и записаны в `VERSIONS.md`:

| Компонент | Версия чарта | Приложение |
|---|---|---|
| Strimzi Kafka Operator | 1.3.0 | 1.3.0 |
| Flink Kubernetes Operator | 1.16.1 | 1.16.1 |
| Altinity ClickHouse Operator | 0.27.4 | 0.27.4 |
| Temporal | 1.7.0 | 1.32.0 (образ переопределён на 1.32.1) |

## Как применить в облаке

```bash
# Операторы
helm repo add strimzi https://strimzi.io/charts
helm install strimzi strimzi/strimzi-kafka-operator \
  --version 1.3.0 -n kafka --create-namespace

helm install flink-operator \
  https://downloads.apache.org/flink/flink-kubernetes-operator-1.16.1/flink-kubernetes-operator-1.16.1.tgz \
  -n flink --create-namespace

helm repo add altinity https://docs.altinity.com/clickhouse-operator
helm install clickhouse-operator altinity/altinity-clickhouse-operator \
  --version 0.27.4 -n clickhouse --create-namespace

helm repo add temporal https://go.temporal.io/helm-charts
helm install temporal temporal/temporal --version 1.7.0 \
  -n temporal --create-namespace -f temporal/values.yaml

# Ресурсы
kubectl apply -f strimzi/kafka-cluster.yaml
kubectl apply -f clickhouse/clickhouse-installation.yaml
kubectl apply -f flink/flink-deployment.yaml
kubectl apply -f citus/
```

Секреты во всех манифестах — только ссылки на Vault через
`VaultStaticSecret`. Паролей в файлах нет; `make lint` это проверяет.
