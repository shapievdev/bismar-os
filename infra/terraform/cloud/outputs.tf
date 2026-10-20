# Выводы для настройки приложений.
#
# Паролей здесь нет и быть не может: они создаются из Vault
# отдельным шагом, а terraform output попадает в лог CI.

output "k8s_cluster_id" {
  description = "ID кластера Kubernetes"
  value       = yandex_kubernetes_cluster.bismar.id
}

output "k8s_endpoint" {
  description = "Внутренний адрес API-сервера"
  value       = yandex_kubernetes_cluster.bismar.master[0].internal_v4_endpoint
}

output "postgres_hosts" {
  description = "FQDN хостов PostgreSQL"
  value       = [for h in yandex_mdb_postgresql_cluster.bismar.host : h.fqdn]
}

output "kafka_bootstrap" {
  description = "Адреса брокеров Kafka"
  value       = yandex_mdb_kafka_cluster.bismar.host[*].name
}

output "clickhouse_hosts" {
  description = "FQDN хостов ClickHouse"
  value       = [for h in yandex_mdb_clickhouse_cluster.bismar.host : h.fqdn]
}

output "lake_bucket" {
  description = "Бакет Object Storage для Iceberg и чекпоинтов"
  value       = yandex_storage_bucket.lake.bucket
}
