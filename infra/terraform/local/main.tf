# Локальный kind-кластер из 3 узлов.
#
# Stateful-компоненты (PostgreSQL+Citus, Kafka, ClickHouse, Keycloak, Temporal)
# в локальном k8s-режиме НЕ дублируются: узлы подключаются к docker-сети
# compose-профиля, поэтому поды обращаются к уже поднятым контейнерам.
# Прод-путь с операторами — в deploy/k8s/platform/.
resource "kind_cluster" "bismar" {
  name           = var.cluster_name
  node_image     = var.node_image
  wait_for_ready = true

  kind_config {
    kind        = "Cluster"
    api_version = "kind.x-k8s.io/v1alpha4"

    node {
      role = "control-plane"

      kubeadm_config_patches = [
        yamlencode({
          kind = "InitConfiguration"
          nodeRegistration = {
            kubeletExtraArgs = {
              node-labels = "ingress-ready=true"
            }
          }
        })
      ]

      # 30080/30443 — Istio ingress gateway, 30200 — Vault UI и API.
      # NodePort, а не LoadBalancer: в kind нет провайдера облачных
      # балансировщиков, и Service типа LoadBalancer навсегда остался
      # бы в состоянии pending.
      extra_port_mappings {
        container_port = 30080
        host_port      = 18080
        protocol       = "TCP"
      }
      extra_port_mappings {
        container_port = 30443
        host_port      = 18443
        protocol       = "TCP"
      }
      extra_port_mappings {
        container_port = 30200
        host_port      = 18200
        protocol       = "TCP"
      }
    }

    node {
      role = "worker"
    }

    node {
      role = "worker"
    }
  }
}

# Подключение узлов kind к сети compose.
#
# Без этого поды не видят ни Citus, ни Kafka: kind создаёт свою сеть
# `kind`, а compose живёт в `bismar_default`. Контейнер в двух сетях —
# самый простой способ связать их, не настраивая маршрутизацию.
#
# Альтернатива «поднять Kafka и Citus второй раз внутри kind» отвергнута
# не из экономии, а по сути: тогда k8s-режим работал бы с другими
# данными, и сравнивать поведение было бы бессмысленно.
# Сеть создаёт compose, terraform только убеждается, что она есть:
# data, а не resource. Resource создал бы вторую сеть с тем же именем
# и удалил бы её при destroy вместе со связностью compose-профиля.
data "docker_network" "compose" {
  name = var.compose_network
}

# terraform_data, а не null_resource: встроенный ресурс с теми же
# возможностями и без зависимости от провайдера null.
resource "terraform_data" "join_compose_network" {
  for_each = toset([
    "${var.cluster_name}-control-plane",
    "${var.cluster_name}-worker",
    "${var.cluster_name}-worker2",
  ])

  triggers_replace = {
    cluster = kind_cluster.bismar.id
    network = data.docker_network.compose.id
  }

  provisioner "local-exec" {
    # `|| true`: повторный apply не должен падать на «уже подключён».
    command = <<-EOT
      docker network connect ${var.compose_network} ${each.key} 2>/dev/null \
        || echo "узел ${each.key} уже в сети ${var.compose_network}"
    EOT
  }

  depends_on = [kind_cluster.bismar]
}

resource "kubernetes_namespace_v1" "bismar" {
  metadata {
    name = var.namespace

    labels = {
      # Ambient-режим Istio включается ЛЕЙБЛОМ НА NAMESPACE, а не
      # аннотацией на поде: ztunnel перехватывает трафик на уровне
      # узла, и подам не нужен sidecar. Подробности — ADR-0010.
      "istio.io/dataplane-mode"   = "ambient"
      "app.kubernetes.io/part-of" = "bismar-ai-os"
    }
  }

  depends_on = [kind_cluster.bismar]
}

resource "kubernetes_namespace_v1" "platform" {
  metadata {
    name = var.platform_namespace

    labels = {
      # Платформенный namespace НЕ в ambient-режиме: Vault сам
      # завершает TLS, и перехват трафика ztunnel'ом здесь добавил бы
      # второй слой шифрования без пользы.
      "app.kubernetes.io/part-of" = "bismar-ai-os"
    }
  }

  depends_on = [kind_cluster.bismar]
}
