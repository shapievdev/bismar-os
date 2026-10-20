#!/usr/bin/env bash
# Поднимает k8s-режим: kind + Istio + Vault + Argo CD + сервисы.
#
# Предварительное условие — поднятый профиль core в compose. Это не
# прихоть: узлы kind подключаются к его docker-сети, и stateful-часть
# (Citus, Kafka, ClickHouse, Keycloak, Temporal) берётся оттуда.
# Без compose поды поднимутся и будут падать на недоступной базе.
#
# Порядок шагов и причины:
#   1. проверка инструментов — чтобы падать на понятном сообщении,
#      а не на середине terraform apply;
#   2. terraform apply — кластер, Istio, Vault, VSO, Argo CD;
#   3. загрузка образов в kind — иначе поды уйдут в ImagePullBackOff:
#      образы собраны локально и в реестре их нет;
#   4. vault-seed — секреты в Vault ДО приложений, иначе VSO создаст
#      пустые Secret'ы и поды не стартуют;
#   5. корневое приложение Argo CD — дальше он разворачивает сам.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TF_DIR="$ROOT/infra/terraform/local"
COMPOSE_DIR="$ROOT/deploy/compose"

if [[ -f "$ROOT/.env" ]]; then
    set -a
    # shellcheck disable=SC1091
    . "$ROOT/.env"
    set +a
fi

CLUSTER="${KIND_CLUSTER_NAME:-bismar}"
COMPOSE_NETWORK="${COMPOSE_NETWORK:-bismar_default}"
IMAGE_TAG="${K8S_IMAGE_TAG:-1}"
GIT_REPO_URL="${K8S_GIT_REPO_URL:-}"
GIT_REVISION="${K8S_GIT_REVISION:-HEAD}"

#######################################################################
# 1. Инструменты и предусловия
#######################################################################

missing=()
for tool in docker terraform kubectl kind; do
    command -v "$tool" >/dev/null 2>&1 || missing+=("$tool")
done
if [[ ${#missing[@]} -gt 0 ]]; then
    echo "k8s-up: не хватает инструментов: ${missing[*]}" >&2
    echo "" >&2
    echo "Установка на macOS:  brew install terraform kubectl kind" >&2
    echo "Установка на Linux:  см. README, раздел «Требования»" >&2
    exit 1
fi

if ! docker network inspect "$COMPOSE_NETWORK" >/dev/null 2>&1; then
    echo "k8s-up: docker-сети ${COMPOSE_NETWORK} нет." >&2
    echo "" >&2
    echo "Сначала поднимите профиль core: make up-core" >&2
    echo "Узлы kind подключаются к этой сети, чтобы поды видели" >&2
    echo "Citus, Kafka и ClickHouse из compose, а не поднимали их" >&2
    echo "второй раз." >&2
    exit 1
fi

if [[ -z "${VAULT_DEV_ROOT_TOKEN:-}" ]]; then
    echo "k8s-up: VAULT_DEV_ROOT_TOKEN не задан в .env." >&2
    echo "Это корневой токен Vault в dev-режиме. Значения по умолчанию" >&2
    echo "у него нет осознанно: токен по умолчанию — это секрет в коде." >&2
    exit 1
fi

# Репозиторий для Argo CD. Без удалённого — берём локальный путь
# и говорим об этом: GitOps из рабочей копии не отследит коммиты,
# но позволяет поднять окружение без доступа в сеть.
if [[ -z "$GIT_REPO_URL" ]]; then
    if GIT_REMOTE="$(git -C "$ROOT" remote get-url origin 2>/dev/null)"; then
        GIT_REPO_URL="$GIT_REMOTE"
        echo "k8s-up: Argo CD будет синхронизироваться с ${GIT_REPO_URL}"
    else
        echo "k8s-up: у репозитория нет remote origin."
        echo "  Argo CD нечего синхронизировать: он читает манифесты из git,"
        echo "  а не из файловой системы хоста."
        echo "  Укажите K8S_GIT_REPO_URL в .env или добавьте remote."
        echo "  Дальше поднимется всё, кроме приложений — их можно"
        echo "  поставить вручную: helm install из deploy/k8s/charts."
        GIT_REPO_URL=""
    fi
fi

#######################################################################
# 2. Terraform: кластер и платформа
#######################################################################

echo ""
echo "══ k8s-up: terraform apply (кластер, Istio, Vault, Argo CD)"
export TF_VAR_vault_dev_root_token="$VAULT_DEV_ROOT_TOKEN"
export TF_VAR_compose_network="$COMPOSE_NETWORK"
export TF_VAR_cluster_name="$CLUSTER"
export TF_VAR_keycloak_external_url="${KEYCLOAK_URL_HOST:-http://localhost:8088}"
export TF_VAR_keycloak_realm="${KEYCLOAK_REALM:-bismar}"
[[ -n "$GIT_REPO_URL" ]] && export TF_VAR_git_repo_url="$GIT_REPO_URL"
export TF_VAR_git_revision="$GIT_REVISION"

terraform -chdir="$TF_DIR" init -upgrade -input=false
terraform -chdir="$TF_DIR" apply -auto-approve -input=false

KUBECONFIG_PATH="$(terraform -chdir="$TF_DIR" output -raw kubeconfig_path)"
export KUBECONFIG="$KUBECONFIG_PATH"
echo "k8s-up: kubeconfig — ${KUBECONFIG_PATH}"

#######################################################################
# 3. Образы в kind
#######################################################################

echo ""
echo "══ k8s-up: загружаю образы в kind"
# kind не видит локальный демон docker: у него свой containerd.
# Без явной загрузки поды уходят в ImagePullBackOff, пытаясь
# скачать образ, которого нет ни в одном реестре.
for svc in api-gateway catalog-svc orders-svc stock-svc; do
    image="bismar/${svc}:${IMAGE_TAG}"
    if docker image inspect "$image" >/dev/null 2>&1; then
        echo "  ${image}"
        kind load docker-image "$image" --name "$CLUSTER"
    else
        echo "  ✘ образа ${image} нет локально." >&2
        echo "    Соберите: make images" >&2
    fi
done

#######################################################################
# 4. Секреты в Vault
#######################################################################

echo ""
echo "══ k8s-up: заливаю секреты в Vault"
"$ROOT/scripts/vault-seed.sh"

#######################################################################
# 5. Приложения через Argo CD
#######################################################################

if [[ -z "$GIT_REPO_URL" ]]; then
    echo ""
    echo "══ k8s-up: приложения пропущены — нет git-репозитория для Argo CD"
    echo "Кластер, Istio, Vault и Argo CD поднят. Проверка: make smoke-k8s"
    exit 0
fi

echo ""
echo "══ k8s-up: применяю манифесты приложений"

RENDER_DIR="$(mktemp -d)"
trap 'rm -rf "$RENDER_DIR"' EXIT

# Плейсхолдеры подставляются здесь, а в git остаются как есть:
# lint-repo.sh не пропустил бы в манифестах тег latest, а конкретный
# тег в репозитории означал бы правку манифеста при каждой сборке.
render() {
    sed -e "s|__GIT_REPO_URL__|${GIT_REPO_URL}|g" \
        -e "s|__GIT_REVISION__|${GIT_REVISION}|g" \
        -e "s|__IMAGE_TAG__|${IMAGE_TAG}|g" "$1"
}

render "$ROOT/deploy/k8s/argocd-root-app.yaml" > "$RENDER_DIR/root-app.yaml"
kubectl apply -f "$RENDER_DIR/root-app.yaml"

# Values с подставленным тегом нужны Argo CD из git, а не с хоста.
# Поэтому если тег в values остался плейсхолдером, Argo CD
# отрендерит его буквально и под уйдёт в ErrImagePull — скажем
# об этом прямо, а не оставим выяснять по событиям пода.
if grep -q "__IMAGE_TAG__" "$ROOT/deploy/k8s/values/api-gateway.yaml"; then
    echo ""
    echo "ВНИМАНИЕ: в deploy/k8s/values/*.yaml тег образа —"
    echo "плейсхолдер __IMAGE_TAG__. Argo CD читает их ИЗ GIT, поэтому"
    echo "подстановка на хосте до него не доходит."
    echo ""
    echo "Варианты:"
    echo "  1) закоммитить конкретный тег в values (прод-путь:"
    echo "     это и есть GitOps — версия приложения живёт в git);"
    echo "  2) поставить сервисы напрямую, минуя Argo CD:"
    echo "       helm install api-gateway deploy/k8s/charts/go-service \\"
    echo "         -n bismar -f deploy/k8s/values/api-gateway.yaml \\"
    echo "         --set image.tag=${IMAGE_TAG}"
    echo ""
fi

echo ""
echo "══ k8s-up: готово"
echo ""
echo "  kubeconfig:   export KUBECONFIG=${KUBECONFIG_PATH}"
echo "  Argo CD:      kubectl -n argocd port-forward svc/argocd-server 8081:80"
echo "  Vault UI:     http://localhost:18200/ui"
echo "  Ingress:      http://localhost:18080"
echo ""
echo "  Проверка:     make smoke-k8s"
