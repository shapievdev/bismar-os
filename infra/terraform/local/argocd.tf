# Argo CD.
#
# Terraform ставит только Argo CD. Всё остальное — Go-сервисы, политики
# Istio, VaultStaticSecret — разворачивает сам Argo CD из каталога
# deploy/k8s/apps. Так граница ответственности совпадает с границей
# инструментов: terraform владеет кластером и платформой, Argo CD —
# приложениями.
#
# Если бы terraform ставил и приложения, у каждого приложения было бы
# два владельца, и `terraform apply` возвращал бы к состоянию из git
# ровно то, что Argo CD только что синхронизировал — или наоборот.
#
# Корневое приложение (app-of-apps) НЕ создаётся здесь, а применяется
# kubectl'ом из scripts/k8s-up.sh. Причина техническая и важная:
# kubernetes_manifest читает схему CRD на этапе plan, а CRD Argo CD
# появляются только после его установки — то есть первый apply
# в чистом окружении падал бы всегда.

resource "kubernetes_namespace_v1" "argocd" {
  metadata {
    name = "argocd"
    labels = {
      "app.kubernetes.io/part-of" = "bismar-ai-os"
    }
  }

  depends_on = [kind_cluster.bismar]
}

resource "helm_release" "argocd" {
  name       = "argocd"
  repository = "https://argoproj.github.io/argo-helm"
  chart      = "argo-cd"
  version    = var.argocd_chart_version
  namespace  = kubernetes_namespace_v1.argocd.metadata[0].name

  set = [
    # insecure: TLS завершает Istio ingress gateway, а Argo CD внутри
    # кластера слушает HTTP. Двойной TLS потребовал бы сертификата,
    # который всё равно был бы самоподписанным.
    { name = "configs.params.server\\.insecure", value = "true" },
    { name = "configs.cm.url", value = "http://localhost:18080/argocd" },

    # Dex отключён: он нужен для провайдеров без OIDC, а Keycloak —
    # OIDC-провайдер, и лишний прокси между ними только добавляет
    # место, где может сломаться вход.
    { name = "dex.enabled", value = "false" },

    { name = "configs.rbac.scopes", value = "[groups]" },
    # По умолчанию — только чтение: пользователь, не попавший ни
    # в одну группу, не должен получать права на синхронизацию.
    { name = "configs.rbac.policy\\.default", value = "role:readonly" },

    { name = "controller.replicas", value = "1" },
    { name = "server.replicas", value = "1" },
    { name = "repoServer.replicas", value = "1" },
    { name = "applicationSet.replicas", value = "1" },

    { name = "redis.resources.requests.memory", value = "64Mi" },
    { name = "redis.resources.limits.memory", value = "128Mi" },
    { name = "controller.resources.limits.memory", value = "512Mi" },
    { name = "server.resources.limits.memory", value = "256Mi" },
    { name = "repoServer.resources.limits.memory", value = "384Mi" },
  ]

  # Многострочные значения — через values, а не set: в set перевод
  # строки пришлось бы экранировать, и YAML внутри стал бы нечитаемым.
  values = [
    yamlencode({
      configs = {
        cm = {
          # Вход через Keycloak, как и во всё остальное окружение.
          # Клиент argocd уже есть в realm (deploy/compose/conf/keycloak).
          #
          # clientSecret здесь — ССЫЛКА на ключ Secret'а argocd-secret,
          # а не значение: сам секрет лежит в Vault и приезжает через
          # VSO (deploy/k8s/apps/platform-secrets.yaml).
          "oidc.config" = yamlencode({
            name     = "Keycloak"
            issuer   = "${var.keycloak_external_url}/realms/${var.keycloak_realm}"
            clientID = "argocd"
            # $-ссылка разрешается самим Argo CD из argocd-secret.
            clientSecret    = "$oidc.keycloak.clientSecret"
            requestedScopes = ["openid", "profile", "email"]
            requestedIDTokenClaims = {
              groups = { essential = true }
            }
          })
        }
        rbac = {
          # Группы приходят из Keycloak в claim groups.
          "policy.csv" = join("\n", [
            "g, bismar-admins, role:admin",
            "g, bismar-analysts, role:readonly",
          ])
        }
      }
    })
  ]

  wait       = true
  timeout    = 600
  depends_on = [helm_release.istio_ingress]
}
