# Vault и Vault Secrets Operator.
#
# В k8s-режиме секреты приходят ТОЛЬКО из Vault (правило 5 ТЗ).
# Ни одного пароля в манифестах нет — `make lint` это проверяет,
# сканируя deploy/k8s и infra/terraform.
#
# Как это работает:
#   1. Vault поднимается в dev-режиме и хранит значения в KV v2;
#   2. значения заливает scripts/vault-seed.sh из .env — единственного
#      места, где они лежат локально;
#   3. Vault Secrets Operator читает VaultStaticSecret и материализует
#      обычные Secret'ы в namespace bismar;
#   4. поды монтируют эти Secret'ы как переменные окружения.
#
# Почему dev-режим: Vault без него требует распечатывания (unseal)
# после каждого перезапуска — пять ключей Шамира, которые надо куда-то
# положить. Для окружения, которое поднимают и гасят, это ритуал без
# пользы. Прод-путь (Raft + auto-unseal через KMS) описан в README,
# и dev-режим назван заглушкой там же, а не замаскирован.

resource "helm_release" "vault" {
  name       = "vault"
  repository = "https://helm.releases.hashicorp.com"
  chart      = "vault"
  version    = var.vault_chart_version
  namespace  = kubernetes_namespace_v1.platform.metadata[0].name

  set = [
    { name = "server.dev.enabled", value = "true" },

    # Один узел: HA-режим на ноутбуке означал бы три пода Vault,
    # из которых два ничего не делают.
    { name = "server.ha.enabled", value = "false" },
    { name = "server.standalone.enabled", value = "false" },

    # Инжектор отключён осознанно: секреты доставляет VSO. Два
    # механизма доставки одного секрета — это два места, где он
    # может разойтись.
    { name = "injector.enabled", value = "false" },

    { name = "server.service.type", value = "NodePort" },
    { name = "server.service.nodePort", value = "30200" },

    { name = "server.resources.requests.memory", value = "128Mi" },
    { name = "server.resources.limits.memory", value = "256Mi" },
    { name = "ui.enabled", value = "true" },
  ]

  # Корневой токен — отдельно и как sensitive: в обычном set он попал
  # бы в вывод terraform plan.
  set_sensitive = [
    { name = "server.dev.devRootToken", value = var.vault_dev_root_token },
  ]

  wait       = true
  timeout    = 300
  depends_on = [kubernetes_namespace_v1.platform]
}

# Kubernetes-аутентификация: VSO получает доступ к Vault по токену
# своего ServiceAccount, а не по статическому токену в манифесте.
# Это и есть разница между «секреты в Vault» и «секрет для доступа
# к секретам в манифесте».
resource "vault_auth_backend" "kubernetes" {
  type = "kubernetes"

  depends_on = [helm_release.vault]
}

resource "vault_kubernetes_auth_backend_config" "config" {
  backend = vault_auth_backend.kubernetes.path
  # Адрес изнутри кластера: Vault проверяет токен через API-сервер.
  kubernetes_host = "https://kubernetes.default.svc:443"

  depends_on = [vault_auth_backend.kubernetes]
}

resource "vault_mount" "bismar" {
  path        = "bismar"
  type        = "kv"
  options     = { version = "2" }
  description = "Секреты BISMAR AI OS для k8s-режима"

  depends_on = [helm_release.vault]
}

# Политика только на чтение и только своего пути: VSO не должен
# иметь права записи, иначе скомпрометированный оператор может
# подменить секреты, а не только прочитать их.
resource "vault_policy" "bismar_reader" {
  name = "bismar-reader"

  policy = <<-EOT
    path "bismar/data/*" {
      capabilities = ["read"]
    }
    path "bismar/metadata/*" {
      capabilities = ["read", "list"]
    }
  EOT

  depends_on = [vault_mount.bismar]
}

resource "vault_kubernetes_auth_backend_role" "vso" {
  backend   = vault_auth_backend.kubernetes.path
  role_name = "bismar-vso"
  # Конкретный ServiceAccount и конкретные namespace'ы, а не "*":
  # роль, привязанная к любому SA, означает, что доступ к секретам
  # получает любой под в кластере.
  bound_service_account_names      = ["vault-secrets-operator-controller-manager"]
  bound_service_account_namespaces = [var.platform_namespace]
  token_policies                   = [vault_policy.bismar_reader.name]
  token_ttl                        = 3600

  depends_on = [vault_policy.bismar_reader]
}

resource "helm_release" "vault_secrets_operator" {
  name       = "vault-secrets-operator"
  repository = "https://helm.releases.hashicorp.com"
  chart      = "vault-secrets-operator"
  version    = var.vault_secrets_operator_version
  namespace  = kubernetes_namespace_v1.platform.metadata[0].name

  set = [
    # Соединение и метод аутентификации задаются один раз здесь,
    # а не в каждом VaultStaticSecret: иначе адрес Vault пришлось бы
    # повторять в каждом манифесте приложения.
    { name = "defaultVaultConnection.enabled", value = "true" },
    {
      name  = "defaultVaultConnection.address"
      value = "http://vault.${var.platform_namespace}.svc.cluster.local:8200"
    },
    { name = "defaultVaultConnection.skipTLSVerify", value = "true" },

    { name = "defaultAuthMethod.enabled", value = "true" },
    { name = "defaultAuthMethod.namespace", value = var.namespace },
    { name = "defaultAuthMethod.method", value = "kubernetes" },
    { name = "defaultAuthMethod.mount", value = "kubernetes" },
    {
      name  = "defaultAuthMethod.kubernetes.role"
      value = vault_kubernetes_auth_backend_role.vso.role_name
    },
    { name = "defaultAuthMethod.kubernetes.serviceAccount", value = "default" },

    { name = "controller.manager.resources.requests.memory", value = "64Mi" },
    { name = "controller.manager.resources.limits.memory", value = "192Mi" },
  ]

  wait    = true
  timeout = 300
  depends_on = [
    vault_kubernetes_auth_backend_role.vso,
    kubernetes_namespace_v1.bismar,
  ]
}
