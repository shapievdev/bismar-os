# Istio в режиме ambient.
#
# Четыре чарта вместо одного istioctl: так версия сервис-меша попадает
# в git тем же способом, что остальные компоненты, и обновление —
# это diff, а не команда в терминале.
#
# Порядок обязателен: base (CRD) → istiod (control plane) → cni →
# ztunnel (data plane) → gateway. Чарт, поставленный раньше своих CRD,
# падает с «no matches for kind», и выглядит это как ошибка чарта,
# а не как ошибка порядка.
#
# Почему ambient, а не sidecar — ADR-0010. Коротко: 12 сервисов × по
# sidecar'у с 200 МБ лимита — это 2,4 ГБ на ноутбуке только за mTLS.
#
# Синтаксис `set = [{...}]` — это провайдер helm 3.x: там set стал
# списком объектов вместо блоков.

locals {
  istio_repo = "https://istio-release.storage.googleapis.com/charts"
}

resource "kubernetes_namespace_v1" "istio_system" {
  metadata {
    name = "istio-system"
    labels = {
      "app.kubernetes.io/part-of" = "bismar-ai-os"
    }
  }

  depends_on = [kind_cluster.bismar]
}

resource "helm_release" "istio_base" {
  name       = "istio-base"
  repository = local.istio_repo
  chart      = "base"
  version    = var.istio_version
  namespace  = kubernetes_namespace_v1.istio_system.metadata[0].name

  set = [
    { name = "defaultRevision", value = "default" },
  ]

  wait    = true
  timeout = 300
}

resource "helm_release" "istiod" {
  name       = "istiod"
  repository = local.istio_repo
  chart      = "istiod"
  version    = var.istio_version
  namespace  = kubernetes_namespace_v1.istio_system.metadata[0].name

  set = [
    { name = "profile", value = "ambient" },

    # Ресурсы занижены относительно дефолта: control plane на 12
    # сервисов не нуждается в 2 ГБ, а на ноутбуке эти 2 ГБ нужны
    # ClickHouse.
    { name = "pilot.resources.requests.cpu", value = "100m" },
    { name = "pilot.resources.requests.memory", value = "256Mi" },
    { name = "pilot.resources.limits.memory", value = "512Mi" },

    # Трассировка Istio уходит в тот же OTel Collector, что и трейсы
    # сервисов: иначе путь запроса распадался бы на два несвязанных
    # набора спанов — «до меша» и «в меше».
    { name = "meshConfig.enableTracing", value = "true" },
    {
      name  = "meshConfig.defaultConfig.tracing.zipkin.address"
      value = "otel-collector:9411"
    },
    # Сэмплирование строкой: число Helm привёл бы к целому, а istiod
    # ждёт здесь строковое представление процента.
    { name = "meshConfig.defaultConfig.tracing.sampling", value = "100" },

    # Логи доступа в stdout: в ambient-режиме это единственный способ
    # увидеть, что ztunnel вообще пропустил запрос.
    { name = "meshConfig.accessLogFile", value = "/dev/stdout" },
  ]

  wait       = true
  timeout    = 600
  depends_on = [helm_release.istio_base]
}

resource "helm_release" "istio_cni" {
  name       = "istio-cni"
  repository = local.istio_repo
  chart      = "cni"
  version    = var.istio_version
  namespace  = kubernetes_namespace_v1.istio_system.metadata[0].name

  set = [
    { name = "profile", value = "ambient" },
    # Пути CNI в kind заданы явно: при неверном пути плагин ставится
    # не туда, поды поднимаются, а трафик не перехватывается — и это
    # выглядит как «ambient не работает», а не как ошибка установки.
    { name = "cniConfDir", value = "/etc/cni/net.d" },
    { name = "cniBinDir", value = "/opt/cni/bin" },
  ]

  wait       = true
  timeout    = 300
  depends_on = [helm_release.istiod]
}

resource "helm_release" "ztunnel" {
  name       = "ztunnel"
  repository = local.istio_repo
  chart      = "ztunnel"
  version    = var.istio_version
  namespace  = kubernetes_namespace_v1.istio_system.metadata[0].name

  set = [
    { name = "resources.requests.cpu", value = "50m" },
    { name = "resources.requests.memory", value = "64Mi" },
    { name = "resources.limits.memory", value = "256Mi" },
  ]

  wait       = true
  timeout    = 300
  depends_on = [helm_release.istio_cni]
}

# Ingress gateway.
#
# В ambient-режиме у gateway по-прежнему есть прокси Envoy: ambient
# убирает sidecar'ы у приложений, но точка входа в меш — это полноценный
# L7-прокси, иначе некуда применять маршрутизацию и ретраи.
resource "helm_release" "istio_ingress" {
  name       = "istio-ingressgateway"
  repository = local.istio_repo
  chart      = "gateway"
  version    = var.istio_version
  namespace  = kubernetes_namespace_v1.istio_system.metadata[0].name

  set = [
    # NodePort, а не LoadBalancer: в kind нет провайдера облачных
    # балансировщиков, и Service типа LoadBalancer навсегда остался бы
    # в состоянии pending.
    { name = "service.type", value = "NodePort" },

    # Порты фиксированы, потому что проброшены в kind_config:
    # случайный NodePort сделал бы проброс бесполезным.
    { name = "service.ports[0].name", value = "http2" },
    { name = "service.ports[0].port", value = "80" },
    { name = "service.ports[0].targetPort", value = "80" },
    { name = "service.ports[0].nodePort", value = "30080" },
    { name = "service.ports[1].name", value = "https" },
    { name = "service.ports[1].port", value = "443" },
    { name = "service.ports[1].targetPort", value = "443" },
    { name = "service.ports[1].nodePort", value = "30443" },

    { name = "resources.requests.cpu", value = "50m" },
    { name = "resources.requests.memory", value = "64Mi" },
    { name = "resources.limits.memory", value = "256Mi" },
  ]

  wait       = true
  timeout    = 300
  depends_on = [helm_release.ztunnel]
}
