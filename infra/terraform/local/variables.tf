variable "cluster_name" {
  description = "Имя kind-кластера"
  type        = string
  default     = "bismar"
}

variable "node_image" {
  description = <<-EOT
    Образ узла kind (версия Kubernetes), закреплённый дайджестом.

    Дайджест, а не только тег: kind перевыпускает теги узловых образов
    при пересборке, и кластер, собранный «по тому же тегу» через месяц,
    может отличаться по версии kubelet.

    v1.34.11, а не последняя v1.37.0: Istio закреплён на 1.30.6
    (см. VERSIONS.md, решение 15), и запас в одну минорную версию
    Kubernetes надёжнее, чем проверка совместимости на ходу.
  EOT
  type        = string
  default     = "kindest/node:v1.34.11@sha256:44e222ee2132dab25ff87301682f89eb82c7880ea3a1bf543bfe9708fd08d67d"
}

variable "compose_network" {
  description = <<-EOT
    Docker-сеть compose-профиля, к которой подключаются узлы kind.
    Нужна, чтобы поды в kind видели stateful-компоненты (Citus, Kafka,
    ClickHouse) из compose, а не поднимали их второй раз.
  EOT
  type        = string
  default     = "bismar_default"
}

variable "istio_version" {
  description = <<-EOT
    Версия Istio. 1.30.6, а не последняя 1.31.2: Helm-чарты для 1.31.x
    не опубликованы в istio-release.storage.googleapis.com/charts
    (проверено 20.10.2026 — все четыре чарта отдают 404).
    Подробности — VERSIONS.md, решение 15.
  EOT
  type        = string
  default     = "1.30.6"
}

variable "argocd_chart_version" {
  description = <<-EOT
    Версия ЧАРТА Argo CD, не приложения. У argo-helm они разные:
    чарт 10.10.5 ставит Argo CD v3.5.5. Путаница между ними —
    классический способ получить «версию, которой нет».
  EOT
  type        = string
  default     = "10.10.5"
}

variable "vault_chart_version" {
  description = "Версия чарта HashiCorp Vault (приложение 2.0.4)"
  type        = string
  default     = "0.34.1"
}

variable "vault_secrets_operator_version" {
  description = <<-EOT
    Версия чарта Vault Secrets Operator. 1.6.0, а не 1.6.1: релиз 1.6.1
    на GitHub есть, а чарта в helm.releases.hashicorp.com на 20.10.2026
    ещё нет.
  EOT
  type        = string
  default     = "1.6.0"
}

variable "namespace" {
  description = "Namespace приложений BISMAR"
  type        = string
  default     = "bismar"
}

variable "platform_namespace" {
  description = "Namespace платформенных компонентов (Vault, VSO)"
  type        = string
  default     = "bismar-platform"
}

variable "vault_dev_root_token" {
  description = <<-EOT
    Корневой токен Vault в dev-режиме. Передаётся из .env через
    TF_VAR_vault_dev_root_token и НЕ имеет значения по умолчанию
    осознанно: токен по умолчанию — это тот самый секрет в коде,
    который запрещает правило 5 ТЗ.

    Vault здесь поднимается в dev-режиме: он держит данные в памяти
    и не требует распечатывания. Для локального окружения это
    осознанный выбор, прод-путь — Raft с auto-unseal, см. README.
  EOT
  type        = string
  sensitive   = true
}

variable "service_images" {
  description = <<-EOT
    Образы Go-сервисов, которые поднимаются в k8s. Теги приходят
    из .env, чтобы compose и kind работали на одних и тех же сборках:
    иначе «в compose работает, в k8s нет» означало бы разные образы,
    а не разную конфигурацию.
  EOT
  type = map(object({
    image = string
    port  = number
  }))
  default = {
    "api-gateway" = { image = "bismar/api-gateway:1", port = 8010 }
    "catalog-svc" = { image = "bismar/catalog-svc:1", port = 9011 }
    "orders-svc"  = { image = "bismar/orders-svc:1", port = 9012 }
    "stock-svc"   = { image = "bismar/stock-svc:1", port = 9013 }
  }
}

variable "keycloak_external_url" {
  description = <<-EOT
    Внешний адрес Keycloak — тот, что попадает в claim `iss` токена.
    Именно внешний: Argo CD получает токен из браузера, и издатель
    в токене будет браузерным адресом, а не внутренним именем
    docker-сети.
  EOT
  type        = string
  default     = "http://localhost:8088"
}

variable "keycloak_realm" {
  description = "Realm Keycloak"
  type        = string
  default     = "bismar"
}

variable "git_repo_url" {
  description = <<-EOT
    Репозиторий, из которого Argo CD разворачивает приложения.
    По умолчанию — локальный путь, смонтированный в контейнер
    repo-server скриптом k8s-up.sh: GitOps без удалённого
    репозитория, чтобы окружение поднималось без доступа в сеть.
  EOT
  type        = string
  default     = "https://github.com/bismar/ai-os.git"
}

variable "git_revision" {
  description = "Ветка или тег, который синхронизирует Argo CD"
  type        = string
  default     = "HEAD"
}
