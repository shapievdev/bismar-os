terraform {
  required_version = ">= 1.16.0"

  required_providers {
    kind = {
      source  = "tehcyx/kind"
      version = "~> 0.11"
    }
    # Провайдер helm 3.x — это переписанный на plugin-framework
    # провайдер с другим синтаксисом: `kubernetes` стал вложенным
    # объектом, а `set` — списком объектов вместо блоков. Версия 2.x
    # не поддерживается осознанно: на ней те же манифесты выглядели бы
    # иначе, и перенос был бы молчаливой правкой.
    helm = {
      source  = "hashicorp/helm"
      version = "~> 3.3"
    }
    # В kubernetes 3.x ресурсы без суффикса _v1 объявлены устаревшими,
    # поэтому везде используются _v1-варианты.
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 3.4"
    }
    vault = {
      source  = "hashicorp/vault"
      version = "~> 5.13"
    }
    # Нужен, чтобы найти docker-сеть compose: узлы kind подключаются
    # к ней, иначе поды не видят Citus, Kafka и ClickHouse.
    docker = {
      source  = "kreuzwerker/docker"
      version = "~> 4.6"
    }
  }
}

# Провайдеры настраиваются от созданного кластера.
#
# Ссылки на атрибуты kind_cluster, а не на файл kubeconfig: файл
# появляется асинхронно, и провайдер, читающий его на этапе plan,
# падает на первом apply в чистом окружении.
provider "kubernetes" {
  host                   = kind_cluster.bismar.endpoint
  client_certificate     = kind_cluster.bismar.client_certificate
  client_key             = kind_cluster.bismar.client_key
  cluster_ca_certificate = kind_cluster.bismar.cluster_ca_certificate
}

provider "helm" {
  kubernetes = {
    host                   = kind_cluster.bismar.endpoint
    client_certificate     = kind_cluster.bismar.client_certificate
    client_key             = kind_cluster.bismar.client_key
    cluster_ca_certificate = kind_cluster.bismar.cluster_ca_certificate
  }
}

provider "docker" {}

# Vault в dev-режиме слушает внутри кластера; terraform обращается
# к нему через NodePort, проброшенный в kind_config.
provider "vault" {
  address = "http://127.0.0.1:18200"
  token   = var.vault_dev_root_token

  # Без дочернего токена: provider по умолчанию создаёт его на время
  # операции, а в dev-режиме Vault перезапускается вместе с подом,
  # и дочерний токен умирает раньше, чем terraform им воспользуется.
  skip_child_token = true
}
