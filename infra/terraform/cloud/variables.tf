variable "cloud_id" {
  description = "ID облака Yandex Cloud"
  type        = string
}

variable "folder_id" {
  description = "ID каталога Yandex Cloud"
  type        = string
}

variable "zone" {
  description = "Зона доступности по умолчанию"
  type        = string
  default     = "ru-central1-a"
}

variable "env" {
  description = "Окружение: prod, stage"
  type        = string
  default     = "stage"
}

variable "k8s_version" {
  description = "Версия Kubernetes в Managed Service for Kubernetes"
  type        = string
  default     = "1.33"
}

variable "pg_version" {
  description = "Версия PostgreSQL в Managed Service for PostgreSQL"
  type        = string
  default     = "17"
}

variable "kafka_version" {
  description = "Версия Kafka в Managed Service for Apache Kafka"
  type        = string
  default     = "3.9"
}

variable "clickhouse_version" {
  description = "Версия ClickHouse в Managed Service for ClickHouse"
  type        = string
  default     = "25.8"
}
