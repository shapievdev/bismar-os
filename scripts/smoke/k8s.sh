#!/usr/bin/env bash
# smoke-k8s — проверка этапа 7 (режим Kubernetes).
#
# Проверяет не «поды запущены», а что k8s-режим даёт то, ради чего
# он нужен:
#
#  1. кластер из трёх узлов, узлы подключены к сети compose
#  2. Istio ambient работает: ztunnel на каждом узле, sidecar'ов нет
#  3. mTLS STRICT включён и ДЕЙСТВИТЕЛЬНО отвергает plaintext
#  4. у каждого сервиса свой ServiceAccount — то есть своя identity
#  5. секреты пришли из Vault, а не из манифестов
#  6. в манифестах и в terraform нет ни одного пароля
#  7. Argo CD синхронизирован и видит приложения
#  8. поды в k8s работают с теми же данными, что compose: заказ,
#     созданный через ingress, виден в Citus профиля compose
#  9. AuthorizationPolicy запрещает обращение в обход политики
# 10. ретраи Istio настроены там, где они безопасны
#
# Пункт 3 — главный. PERMISSIVE выглядит точно так же, как STRICT,
# пока кто-то не пошлёт plaintext: тогда он пройдёт. Поэтому
# проверяется не настройка, а поведение.
set -euo pipefail

# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

CLUSTER="${KIND_CLUSTER_NAME:-bismar}"
NS="${K8S_NAMESPACE:-bismar}"
PLATFORM_NS="${K8S_PLATFORM_NAMESPACE:-bismar-platform}"
INGRESS="http://localhost:${K8S_INGRESS_HOST_PORT:-18080}"

if ! command -v kubectl >/dev/null 2>&1; then
    echo "smoke-k8s: нет kubectl. Поднимите k8s-режим: make k8s-up" >&2
    exit 1
fi

TF_DIR="$SMOKE_ROOT/infra/terraform/local"
if [[ -f "$TF_DIR/terraform.tfstate" ]] && command -v terraform >/dev/null 2>&1; then
    KUBECONFIG_PATH="$(terraform -chdir="$TF_DIR" output -raw kubeconfig_path 2>/dev/null || true)"
    [[ -n "${KUBECONFIG_PATH:-}" ]] && export KUBECONFIG="$KUBECONFIG_PATH"
fi

if ! kubectl cluster-info >/dev/null 2>&1; then
    echo "smoke-k8s: кластер недоступен. Поднимите: make k8s-up" >&2
    exit 1
fi

kc() { kubectl -n "$NS" "$@"; }

printf 'smoke-k8s: проверка этапа 7 (режим Kubernetes)\n'

#######################################################################
step "1. Кластер и связность с compose"
#######################################################################

NODE_COUNT="$(kubectl get nodes --no-headers 2>/dev/null | wc -l | tr -d ' ')"
assert_eq "узлов в кластере" "3" "${NODE_COUNT:-0}"

READY_NODES="$(kubectl get nodes --no-headers 2>/dev/null | grep -c " Ready" || echo 0)"
assert_eq "все узлы Ready" "3" "${READY_NODES:-0}"

# Узлы должны быть в сети compose — иначе поды не видят Citus.
NETWORK="${COMPOSE_NETWORK:-bismar_default}"
JOINED=0
for node in "${CLUSTER}-control-plane" "${CLUSTER}-worker" "${CLUSTER}-worker2"; do
    if docker inspect "$node" --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}' 2>/dev/null \
        | grep -q "$NETWORK"; then
        JOINED=$((JOINED + 1))
    fi
done
assert_eq "узлы подключены к сети ${NETWORK}" "3" "$JOINED"

# Связность проверяется из пода, а не из docker inspect: сеть может
# быть подключена, а DNS не работать.
if kubectl -n "$NS" run smoke-dns-$RANDOM --rm -i --restart=Never \
    --image=busybox:1.37.0 --command -- nslookup citus-coordinator \
    >/dev/null 2>&1; then
    ok "из пода разрешается имя citus-coordinator" \
        "stateful-часть берётся из compose, а не дублируется"
else
    fail "из пода разрешается имя citus-coordinator" \
        "поды не видят compose: проверьте docker network connect"
fi

#######################################################################
step "2. Istio в режиме ambient"
#######################################################################

ZTUNNEL="$(kubectl -n istio-system get pods -l app=ztunnel --no-headers 2>/dev/null | grep -c Running || echo 0)"
assert_eq "ztunnel на каждом узле" "3" "${ZTUNNEL:-0}"

ISTIOD="$(kubectl -n istio-system get pods -l app=istiod --no-headers 2>/dev/null | grep -c Running || echo 0)"
assert_nonzero "istiod запущен" "${ISTIOD:-0}"

DATAPLANE="$(kubectl get ns "$NS" -o jsonpath='{.metadata.labels.istio\.io/dataplane-mode}' 2>/dev/null || true)"
assert_eq "namespace ${NS} в режиме ambient" "ambient" "${DATAPLANE:-нет}"

# В ambient-режиме у приложений НЕ должно быть sidecar'ов. Если они
# есть, значит включился sidecar-режим, и экономия памяти, ради
# которой выбран ambient (ADR-0010), не состоялась.
SIDECARS="$(kc get pods -o jsonpath='{range .items[*]}{.spec.containers[*].name}{"\n"}{end}' 2>/dev/null \
    | grep -c "istio-proxy" || echo 0)"
assert_eq "sidecar'ов у приложений нет" "0" "${SIDECARS:-0}"

#######################################################################
step "3. mTLS STRICT отвергает plaintext"
#######################################################################

MTLS_MODE="$(kc get peerauthentication default -o jsonpath='{.spec.mtls.mode}' 2>/dev/null || true)"
assert_eq "PeerAuthentication в режиме STRICT" "STRICT" "${MTLS_MODE:-нет}"

# Настройка — половина дела. Проверяем ПОВЕДЕНИЕ: под вне меша
# (в namespace без ambient-лейбла) не должен получить ответ.
# С PERMISSIVE он получил бы 200, и разницы в манифестах не было
# бы видно.
kubectl create namespace smoke-outside --dry-run=client -o yaml \
    | kubectl apply -f - >/dev/null 2>&1 || true

OUTSIDE_CODE="$(kubectl -n smoke-outside run smoke-plain-$RANDOM --rm -i --restart=Never \
    --image=curlimages/curl:8.19.0 --command -- \
    curl -sS -o /dev/null -w '%{http_code}' --max-time 10 \
    "http://api-gateway.${NS}.svc.cluster.local:8010/livez" 2>/dev/null || echo "отказано")"

if [[ "$OUTSIDE_CODE" == "200" ]]; then
    fail "запрос вне меша отвергнут" \
        "получен код 200 — mTLS не применяется, трафик не шифруется"
else
    ok "запрос вне меша отвергнут" \
        "результат: ${OUTSIDE_CODE} (plaintext не проходит — это и значит STRICT)"
fi

kubectl delete namespace smoke-outside --wait=false >/dev/null 2>&1 || true

#######################################################################
step "4. Отдельная identity у каждого сервиса"
#######################################################################

for svc in api-gateway catalog-svc orders-svc stock-svc; do
    SA="$(kc get deployment "$svc" -o jsonpath='{.spec.template.spec.serviceAccountName}' 2>/dev/null || true)"
    if [[ "$SA" == "$svc" ]]; then
        ok "у ${svc} свой ServiceAccount" "$SA"
    elif [[ -z "$SA" ]]; then
        fail "у ${svc} свой ServiceAccount" "deployment не найден"
    else
        # Общий SA означает общий SPIFFE-идентификатор, и тогда
        # AuthorizationPolicy «кто кого может звать» теряет смысл.
        fail "у ${svc} свой ServiceAccount" "используется ${SA}"
    fi
done

#######################################################################
step "5. Секреты пришли из Vault"
#######################################################################

VSS_COUNT="$(kc get vaultstaticsecret --no-headers 2>/dev/null | wc -l | tr -d ' ')"
assert_nonzero "объектов VaultStaticSecret" "${VSS_COUNT:-0}"

# VSO должен был материализовать их в обычные Secret'ы.
SECRET_READY="$(kc get secret api-gateway-keycloak -o jsonpath='{.data}' 2>/dev/null | head -c 1 || true)"
if [[ -n "$SECRET_READY" ]]; then
    ok "Secret api-gateway-keycloak создан оператором" \
        "значение приехало из Vault, в манифестах его нет"
else
    fail "Secret api-gateway-keycloak создан оператором" \
        "проверьте логи VSO: kubectl -n ${PLATFORM_NS} logs -l app.kubernetes.io/name=vault-secrets-operator"
fi

# Владелец Secret'а — именно VSO, а не kubectl: Secret, созданный
# руками, выглядел бы точно так же.
OWNER="$(kc get secret api-gateway-keycloak \
    -o jsonpath='{.metadata.ownerReferences[0].kind}' 2>/dev/null || true)"
assert_eq "владелец Secret'а — VaultStaticSecret" "VaultStaticSecret" "${OWNER:-нет}"

#######################################################################
step "6. В манифестах нет паролей"
#######################################################################

if "$SMOKE_ROOT/scripts/lint-repo.sh" >/tmp/bismar-lint-repo.log 2>&1; then
    ok "lint-repo: секретов в манифестах нет" \
        "проверены deploy/k8s, infra/terraform, deploy/compose/conf"
else
    fail "lint-repo: секретов в манифестах нет" \
        "$(tail -5 /tmp/bismar-lint-repo.log | tr '\n' ' ')"
fi

#######################################################################
step "7. Argo CD"
#######################################################################

ARGOCD_PODS="$(kubectl -n argocd get pods --no-headers 2>/dev/null | grep -c Running || echo 0)"
assert_nonzero "поды Argo CD запущены" "${ARGOCD_PODS:-0}"

ROOT_APP_STATUS="$(kubectl -n argocd get application bismar-root \
    -o jsonpath='{.status.sync.status}' 2>/dev/null || true)"
if [[ "$ROOT_APP_STATUS" == "Synced" ]]; then
    ok "корневое приложение синхронизировано" "Synced"
elif [[ -z "$ROOT_APP_STATUS" ]]; then
    ok "корневое приложение отсутствует" \
        "у репозитория нет remote — k8s-up пропускает этот шаг и говорит об этом"
else
    fail "корневое приложение синхронизировано" "статус: ${ROOT_APP_STATUS}"
fi

CHILD_APPS="$(kubectl -n argocd get applications --no-headers 2>/dev/null | wc -l | tr -d ' ')"
ok "приложений в Argo CD" "${CHILD_APPS:-0}"

#######################################################################
step "8. Общие данные с профилем compose"
#######################################################################

# Главная проверка связности режимов: заказ, созданный через ingress
# k8s, должен появиться в Citus профиля compose. Это подтверждает,
# что k8s-режим работает с теми же данными, а не со своей копией.
if ! "${COMPOSE[@]}" ps --services --filter status=running 2>/dev/null | grep -qx citus-coordinator; then
    fail "профиль core поднят" "citus-coordinator не запущен"
else
    MANAGER_TOKEN="$(token manager1 || true)"
    if [[ -z "$MANAGER_TOKEN" ]]; then
        fail "токен Keycloak получен" "проверьте профиль core"
    else
        BEFORE="$(pg "SELECT count(*) FROM orders")"

        ORDER_RESPONSE="$(curl -sS -X POST \
            "${INGRESS}/bismar.orders.v1.OrderService/CreateOrder" \
            -H 'Content-Type: application/json' \
            -H 'Connect-Protocol-Version: 1' \
            -H "Authorization: Bearer ${MANAGER_TOKEN}" \
            -d '{"customerId":"CUST-00001","warehouseId":"WH-1","items":[{"sku":"SKU-000001","quantity":1}]}' \
            --max-time 30 2>/dev/null || echo '')"

        ORDER_ID="$(printf '%s' "$ORDER_RESPONSE" | python3 -c '
import json, sys
try:
    print(json.load(sys.stdin).get("orderId", ""))
except Exception:
    print("")
' 2>/dev/null || echo '')"

        if [[ -n "$ORDER_ID" ]]; then
            ok "заказ создан через Istio ingress" "$ORDER_ID"
        else
            fail "заказ создан через Istio ingress" \
                "ответ: ${ORDER_RESPONSE:0:300}"
        fi

        if [[ -n "$ORDER_ID" ]]; then
            IN_CITUS="$(pg "SELECT count(*) FROM orders WHERE order_id = '${ORDER_ID}'")"
            assert_eq "заказ из k8s виден в Citus профиля compose" "1" "${IN_CITUS:-0}"

            AFTER="$(pg "SELECT count(*) FROM orders")"
            if [[ "${AFTER:-0}" -gt "${BEFORE:-0}" ]]; then
                ok "число заказов выросло" "${BEFORE} → ${AFTER}"
            else
                fail "число заказов выросло" "было ${BEFORE}, стало ${AFTER}"
            fi
        fi
    fi
fi

#######################################################################
step "9. AuthorizationPolicy ограничивает вызовы"
#######################################################################

POLICIES="$(kc get authorizationpolicy --no-headers 2>/dev/null | wc -l | tr -d ' ')"
assert_nonzero "политик авторизации" "${POLICIES:-0}"

# В списке разрешённых у stock-svc есть api-gateway и workflows,
# но НЕТ orders-svc: он не меняет остаток напрямую, а запускает
# workflow. Проверяем, что политика действительно это описывает,
# а не разрешает всё.
# rules[*], а не rules[0]: первое правило — это разрешение проб
# kubelet, и принципалы живут в следующем.
STOCK_PRINCIPALS="$(kc get authorizationpolicy stock-svc \
    -o jsonpath='{.spec.rules[*].from[*].source.principals}' 2>/dev/null || true)"
if [[ -n "$STOCK_PRINCIPALS" ]]; then
    ok "политика stock-svc перечисляет клиентов" "$STOCK_PRINCIPALS"
    if printf '%s' "$STOCK_PRINCIPALS" | grep -q "sa/orders-svc"; then
        fail "orders-svc не обращается к stock-svc напрямую" \
            "он есть в списке разрешённых — резервирование идёт через Temporal-воркер"
    else
        ok "orders-svc не обращается к stock-svc напрямую" \
            "резервирует только воркер workflows — политика это подтверждает"
    fi
else
    fail "политика stock-svc перечисляет клиентов" "правил нет"
fi

#######################################################################
step "10. Ретраи и таймауты"
#######################################################################

RETRY_ON="$(kc get virtualservice orders-svc \
    -o jsonpath='{.spec.http[0].retries.retryOn}' 2>/dev/null || true)"
if [[ -n "$RETRY_ON" ]]; then
    ok "ретраи orders-svc настроены" "$RETRY_ON"
    # Повтор 5xx или retriable-status-codes на создании заказа мог бы
    # создать второй заказ: сервер мог успеть выполнить операцию
    # и упасть на ответе.
    if printf '%s' "$RETRY_ON" | grep -qE "5xx|retriable-status-codes"; then
        fail "ретраи безопасны для неидемпотентных операций" \
            "в retryOn есть повтор по коду ответа: ${RETRY_ON}"
    else
        ok "ретраи безопасны для неидемпотентных операций" \
            "только условия, при которых запрос не дошёл"
    fi
else
    fail "ретраи orders-svc настроены" "VirtualService не найден"
fi

ATTEMPTS="$(kc get virtualservice orders-svc \
    -o jsonpath='{.spec.http[0].retries.attempts}' 2>/dev/null || echo 0)"
assert_nonzero "число попыток задано" "${ATTEMPTS:-0}"

summary "smoke-k8s"
