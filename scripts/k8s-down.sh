#!/usr/bin/env bash
# Гасит k8s-режим. Профиль compose не трогает.
#
# Через terraform destroy, а не `kind delete cluster`: иначе
# в состоянии terraform остаются ресурсы несуществующего кластера,
# и следующий apply падает на попытке их обновить.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TF_DIR="$ROOT/infra/terraform/local"

if [[ -f "$ROOT/.env" ]]; then
    set -a
    # shellcheck disable=SC1091
    . "$ROOT/.env"
    set +a
fi

CLUSTER="${KIND_CLUSTER_NAME:-bismar}"

if [[ ! -d "$TF_DIR/.terraform" ]]; then
    echo "k8s-down: terraform не инициализирован — кластера, скорее всего, нет."
    # Проверяем всё равно: кластер мог остаться после прерванного apply.
    if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
        echo "k8s-down: кластер ${CLUSTER} есть, удаляю напрямую"
        kind delete cluster --name "$CLUSTER"
    fi
    exit 0
fi

export TF_VAR_vault_dev_root_token="${VAULT_DEV_ROOT_TOKEN:-unused-for-destroy}"
export TF_VAR_compose_network="${COMPOSE_NETWORK:-bismar_default}"
export TF_VAR_cluster_name="$CLUSTER"

echo "k8s-down: terraform destroy"
# Destroy не должен падать из-за недоступного Vault: он уже мог
# умереть вместе с подом, а провайдер пытается к нему обратиться.
# -refresh=false пропускает этот шаг.
if ! terraform -chdir="$TF_DIR" destroy -auto-approve -input=false -refresh=false; then
    echo ""
    echo "k8s-down: terraform destroy не завершился." >&2
    echo "Удаляю кластер напрямую — его состояние всё равно уже неконсистентно." >&2
    kind delete cluster --name "$CLUSTER" || true
    echo ""
    echo "Состояние terraform могло остаться рассогласованным." >&2
    echo "Если следующий apply упадёт: rm -rf ${TF_DIR}/terraform.tfstate*" >&2
    exit 1
fi

# Кластер мог остаться, если провайдер не удалил его: проверяем явно.
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
    echo "k8s-down: кластер ${CLUSTER} остался, удаляю"
    kind delete cluster --name "$CLUSTER"
fi

echo "k8s-down: готово. Профиль compose не затронут — он гасится make down."
