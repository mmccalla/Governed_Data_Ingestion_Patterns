#!/usr/bin/env bash
# Install cluster-scoped operators one time as a cluster administrator.
# Cloud CI deploys skip this step and call install.sh with --skip-operators.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
NS=govingest
STRIMZI=1.3.1 CNPG=0.29.1 ESO=2.14.0

echo "== operators"
kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f -
helm upgrade --install strimzi oci://quay.io/strimzi-helm/strimzi-kafka-operator --version "$STRIMZI" \
  -n strimzi --create-namespace --set "watchNamespaces={$NS}" --timeout 15m --wait
helm repo add cnpg https://cloudnative-pg.github.io/charts >/dev/null
helm repo add external-secrets https://charts.external-secrets.io >/dev/null
helm repo update >/dev/null
helm upgrade --install cnpg cnpg/cloudnative-pg --version "$CNPG" -n cnpg-system --create-namespace --timeout 15m --wait
helm upgrade --install external-secrets external-secrets/external-secrets --version "$ESO" \
  -n external-secrets --create-namespace --timeout 15m --wait

# Lakekeeper validates Kubernetes ServiceAccount tokens with TokenReview.
kubectl apply -f - <<'EOF'
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: lakekeeper-auth-delegator
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: system:auth-delegator
subjects:
  - kind: ServiceAccount
    name: lakekeeper
    namespace: govingest
EOF
echo "operators ready"
