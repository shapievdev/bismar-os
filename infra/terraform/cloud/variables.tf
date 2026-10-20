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

variable "zones" {
  description = <<-EOT
    Зоны доступности и их подсети. Три зоны — минимум для
    регионального мастера Kubernetes и кворума Kafka: с двумя
    зонами потеря одной означает потерю кворума.
  EOT
  type = map(string)
  default = {
    "ru-central1-a" = "10.10.1.0/24"
    "ru-central1-b" = "10.10.2.0/24"
    "ru-central1-d" = "10.10.3.0/24"
  }
}

variable "k8s_service_account_id" {
  description = "Сервисный аккаунт кластера Kubernetes"
  type        = string
}

variable "k8s_node_service_account_id" {
  description = "Сервисный аккаунт узлов (для доступа к реестру образов)"
  type        = string
}

variable "kms_key_id" {
  description = <<-EOT
    Ключ KMS для шифрования бакета. Обязателен: в бакете лежит
    вся история продаж, и шифрование по умолчанию — не опция.
  EOT
  type        = string
}

variable "pg_preset" {
  description = "Класс хостов PostgreSQL"
  type        = string
  default     = "s3-c4-m16"
}

variable "pg_disk_size" {
  description = "Размер диска PostgreSQL, ГБ"
  type        = number
  default     = 200
}

variable "kafka_preset" {
  description = "Класс брокеров Kafka"
  type        = string
  default     = "s3-c4-m16"
}

variable "kafka_disk_size" {
  description = "Размер диска брокера Kafka, ГБ"
  type        = number
  default     = 200
}

variable "clickhouse_preset" {
  description = "Класс хостов ClickHouse"
  type        = string
  default     = "s3-c8-m32"
}

variable "clickhouse_disk_size" {
  description = "Размер диска ClickHouse, ГБ"
  type        = number
  default     = 500
}

variable "lake_bucket_max_size" {
  description = <<-EOT
    Лимит размера бакета в байтах. Задан явно, а не оставлен
    без ограничения: ошибка в джобе Flink, пишущей чекпоинты
    в цикле, иначе обнаруживается по счёту за месяц.
  EOT
  type        = number
  default     = 2199023255552 # 2 ТиБ
}
