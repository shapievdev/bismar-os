# Скелет для российского облака (Yandex Cloud).
#
# Запускается только `terraform validate`, без apply: это шаблон
# для прода, а не часть локального окружения. В CI он проходит
# fmt и validate, чтобы не разойтись с остальным репозиторием.
#
# Что здесь ЕСТЬ: сеть, кластер Kubernetes, управляемые PostgreSQL,
# Kafka и ClickHouse, Object Storage под Iceberg и чекпоинты Flink.
#
# Чего здесь НЕТ и почему:
#   - Citus. Managed Service for PostgreSQL не предоставляет
#     шардирование Citus. На объёмах демо-домена (200 клиентов,
#     миллион заказов в год) шардирование и не нужно; если
#     понадобится — путь описан в deploy/k8s/platform/citus/README.md;
#   - YDB. Serverless-база добавляется одним ресурсом, но журнал
#     движений в проде имеет смысл держать там же, где остальные
#     данные, пока не доказана обратная необходимость;
#   - Temporal, Flink, Trino, OpenMetadata. Они разворачиваются
#     в кластере через Argo CD из того же deploy/k8s, что локально —
#     дублировать их в terraform значило бы иметь два описания
#     одного развёртывания.

resource "yandex_vpc_network" "bismar" {
  name        = "bismar-${var.env}"
  description = "Сеть BISMAR AI OS, окружение ${var.env}"
}

resource "yandex_vpc_subnet" "bismar" {
  for_each = var.zones

  name           = "bismar-${var.env}-${each.key}"
  zone           = each.key
  network_id     = yandex_vpc_network.bismar.id
  v4_cidr_blocks = [each.value]
}

# NAT-шлюз: узлы кластера и хосты БД не должны иметь публичных
# адресов, но им нужен исходящий доступ — за образами и обновлениями.
resource "yandex_vpc_gateway" "nat" {
  name = "bismar-${var.env}-nat"
  shared_egress_gateway {}
}

resource "yandex_vpc_route_table" "egress" {
  name       = "bismar-${var.env}-egress"
  network_id = yandex_vpc_network.bismar.id

  static_route {
    destination_prefix = "0.0.0.0/0"
    gateway_id         = yandex_vpc_gateway.nat.id
  }
}

#######################################################################
# Kubernetes
#######################################################################

resource "yandex_kubernetes_cluster" "bismar" {
  name        = "bismar-${var.env}"
  network_id  = yandex_vpc_network.bismar.id
  description = "Go-сервисы, Istio, Argo CD, Flink, Trino"

  master {
    version = var.k8s_version

    # Региональный мастер: зональный переживает отказ зоны ровно
    # никак, а разница в цене на фоне остального несущественна.
    master_location = [
      for zone, cidr in var.zones : {
        zone      = zone
        subnet_id = yandex_vpc_subnet.bismar[zone].id
      }
    ]

    maintenance_policy {
      auto_upgrade = false
      # Автообновление выключено: минорное обновление Kubernetes
      # может вывести версию за пределы поддержки Istio, и случиться
      # это должно не по расписанию облака.
    }
  }

  release_channel         = "STABLE"
  network_policy_provider = "CALICO"

  service_account_id      = var.k8s_service_account_id
  node_service_account_id = var.k8s_node_service_account_id
}

resource "yandex_kubernetes_node_group" "services" {
  cluster_id = yandex_kubernetes_cluster.bismar.id
  name       = "services-${var.env}"
  version    = var.k8s_version

  instance_template {
    platform_id = "standard-v3"

    resources {
      cores  = 4
      memory = 16
    }

    boot_disk {
      type = "network-ssd"
      size = 64
    }

    network_interface {
      nat        = false
      subnet_ids = [for zone, _ in var.zones : yandex_vpc_subnet.bismar[zone].id]
    }

    scheduling_policy {
      preemptible = false
    }
  }

  scale_policy {
    auto_scale {
      min     = 3
      max     = 9
      initial = 3
    }
  }

  allocation_policy {
    dynamic "location" {
      for_each = var.zones
      content {
        zone = location.key
      }
    }
  }

  maintenance_policy {
    auto_upgrade = false
    auto_repair  = true
  }
}

#######################################################################
# Managed PostgreSQL
#######################################################################

resource "yandex_mdb_postgresql_cluster" "bismar" {
  name        = "bismar-${var.env}"
  environment = var.env == "prod" ? "PRODUCTION" : "PRESTABLE"
  network_id  = yandex_vpc_network.bismar.id

  config {
    version = var.pg_version

    resources {
      resource_preset_id = var.pg_preset
      disk_type_id       = "network-ssd"
      disk_size          = var.pg_disk_size
    }

    # wal_level=logical обязателен для Debezium. Без него CDC
    # не работает вообще, а узнать об этом можно только по пустым
    # топикам.
    postgresql_config = {
      wal_level                       = "logical"
      max_replication_slots           = 10
      max_wal_senders                 = 10
      max_connections                 = 400
      shared_preload_libraries        = "SHARED_PRELOAD_LIBRARIES_PG_STAT_STATEMENTS"
      "autovacuum_vacuum_scale_factor" = 0.05
    }

    backup_window_start {
      hours   = 2
      minutes = 0
    }

    access {
      # Доступ только из кластера, без публичного адреса.
      data_lens = false
      web_sql   = false
    }
  }

  dynamic "host" {
    for_each = var.zones
    content {
      zone             = host.key
      subnet_id        = yandex_vpc_subnet.bismar[host.key].id
      assign_public_ip = false
    }
  }

  maintenance_window {
    type = "WEEKLY"
    day  = "SUN"
    hour = 3
  }
}

#######################################################################
# Managed Kafka
#######################################################################

resource "yandex_mdb_kafka_cluster" "bismar" {
  name        = "bismar-${var.env}"
  environment = var.env == "prod" ? "PRODUCTION" : "PRESTABLE"
  network_id  = yandex_vpc_network.bismar.id
  subnet_ids  = [for zone, _ in var.zones : yandex_vpc_subnet.bismar[zone].id]

  config {
    version          = var.kafka_version
    brokers_count    = 1
    zones            = keys(var.zones)
    assign_public_ip = false
    schema_registry  = true

    kafka {
      resources {
        resource_preset_id = var.kafka_preset
        disk_type_id       = "network-ssd"
        disk_size          = var.kafka_disk_size
      }

      kafka_config {
        # Прод-значения, в отличие от локальных 1/1.
        default_replication_factor = 3
        min_insync_replicas        = 2
        # Транзакции нужны для exactly-once в Flink.
        transaction_max_timeout_ms = 900000
        auto_create_topics_enable  = false
        log_retention_hours        = 168
      }
    }
  }
}

#######################################################################
# Managed ClickHouse
#######################################################################

resource "yandex_mdb_clickhouse_cluster" "bismar" {
  name        = "bismar-${var.env}"
  environment = var.env == "prod" ? "PRODUCTION" : "PRESTABLE"
  network_id  = yandex_vpc_network.bismar.id

  clickhouse {
    resources {
      resource_preset_id = var.clickhouse_preset
      disk_type_id       = "network-ssd"
      disk_size          = var.clickhouse_disk_size
    }
  }

  # Keeper обязателен при репликации: без него ReplacingMergeTree
  # на двух репликах схлопывает дубли независимо и даёт расходящиеся
  # ответы на один запрос.
  zookeeper {
    resources {
      resource_preset_id = "s3-c2-m8"
      disk_type_id       = "network-ssd"
      disk_size          = 20
    }
  }

  dynamic "host" {
    for_each = var.zones
    content {
      type             = "CLICKHOUSE"
      zone             = host.key
      subnet_id        = yandex_vpc_subnet.bismar[host.key].id
      assign_public_ip = false
    }
  }

  database {
    name = "marts"
  }

  database {
    name = "raw"
  }

  # Пользователи и пароли НЕ объявляются здесь: пароль в terraform
  # попал бы в state, а state — это файл, который лежит в бакете
  # и читается всей командой. Пользователи создаются из Vault
  # отдельным шагом (правило 5 ТЗ).

  backup_window_start {
    hours   = 1
    minutes = 0
  }
}

#######################################################################
# Object Storage: Iceberg, чекпоинты Flink, артефакты MLflow
#######################################################################

resource "yandex_storage_bucket" "lake" {
  bucket     = "bismar-${var.env}-lake"
  max_size   = var.lake_bucket_max_size
  folder_id  = var.folder_id

  anonymous_access_flags {
    read        = false
    list        = false
    config_read = false
  }

  versioning {
    # Версионирование для Iceberg не нужно (у него свои снапшоты),
    # но защищает от удаления метаданных по ошибке — а без файла
    # metadata.json таблица перестаёт существовать.
    enabled = true
  }

  server_side_encryption_configuration {
    rule {
      apply_server_side_encryption_by_default {
        kms_master_key_id = var.kms_key_id
        sse_algorithm     = "aws:kms"
      }
    }
  }

  lifecycle_rule {
    id      = "flink-checkpoints"
    enabled = true
    prefix  = "flink/checkpoints/"

    expiration {
      # Чекпоинты старше недели бесполезны: восстановление идёт
      # с последнего, а сэйвпойнты лежат отдельно.
      days = 7
    }
  }
}
