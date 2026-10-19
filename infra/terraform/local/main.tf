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
    }

    node {
      role = "worker"
    }

    node {
      role = "worker"
    }
  }
}
