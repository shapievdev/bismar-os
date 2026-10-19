variable "cluster_name" {
  description = "Имя kind-кластера"
  type        = string
  default     = "bismar"
}

variable "node_image" {
  description = "Образ узла kind (версия Kubernetes)"
  type        = string
  default     = "kindest/node:v1.35.0"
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
  description = "Версия Istio"
  type        = string
  default     = "1.31.2"
}

variable "argocd_version" {
  description = "Версия чарта Argo CD"
  type        = string
  default     = "3.5.5"
}

variable "vault_secrets_operator_version" {
  description = "Версия чарта Vault Secrets Operator"
  type        = string
  default     = "1.6.1"
}

variable "namespace" {
  description = "Namespace приложений BISMAR"
  type        = string
  default     = "bismar"
}
