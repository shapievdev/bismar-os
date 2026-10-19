output "cluster_name" {
  description = "Имя созданного kind-кластера"
  value       = kind_cluster.bismar.name
}

output "kubeconfig_path" {
  description = "Путь к kubeconfig кластера"
  value       = kind_cluster.bismar.kubeconfig_path
}

output "endpoint" {
  description = "Адрес API-сервера"
  value       = kind_cluster.bismar.endpoint
}
