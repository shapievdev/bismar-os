terraform {
  required_version = ">= 1.16.0"

  required_providers {
    yandex = {
      source  = "yandex-cloud/yandex"
      version = "~> 0.160"
    }
  }
}

# Скелет для российского облака. По умолчанию — Yandex Cloud.
# Запускается только `terraform validate`, без apply: это шаблон для прода,
# а не часть локального окружения.
provider "yandex" {
  cloud_id  = var.cloud_id
  folder_id = var.folder_id
  zone      = var.zone
}
