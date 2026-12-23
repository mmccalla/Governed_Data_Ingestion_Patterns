#!/usr/bin/env bash
# Install the platform services in one Kubernetes cluster. The same script runs for kind, GKE, EKS and AKS.
#   deploy/platform/install.sh local          # kind on a laptop or in CI
#   deploy/platform/install.sh gcp|aws|azure  # needs deploy/env/<env>.env (Terraform outputs) and kubectl context
#   deploy/platform/install.sh gcp --skip-operators
# The script is idempotent: run it again after a change.
set -euo pipefail
SKIP_OPERATORS=0
ARGS=()
for arg in "$@"; do
  if [ "$arg" = --skip-operators ]; then SKIP_OPERATORS=1; else ARGS+=("$arg"); fi
done
ENV="${ARGS[0]:?usage: install.sh local|gcp|aws|azure [--skip-operators]}"
HERE="$(cd "$(dirname "$0")" && pwd)"
NS=govingest
STRIMZI=1.3.1 CNPG=0.29.1 ESO=2.14.0 AIRFLOW=1.22.0

VARS='${SILO_ROOT_USER} ${SILO_ROOT_PASSWORD}'
if [ "$ENV" != local ]; then
  set -a; . "$HERE/../env/$ENV.env"; set +a          # values from Terraform outputs (terraform output -json)
  VARS="$VARS $(sed -n 's/^\([A-Z_][A-Z0-9_]*\)=.*/${\1}/p' "$HERE/../env/$ENV.env" | tr '\n' ' ')"
fi
subst() { envsubst "$VARS"; }                        # only the named variables: scripts keep their own $names

secret() {                                            # create a random secret one time; never replace it
  kubectl -n "$NS" get secret "$1" >/dev/null 2>&1 || kubectl -n "$NS" create secret generic "$1" "${@:2}"
}
rand() { head -c 32 /dev/urandom | base64 | tr -dc 'A-Za-z0-9' | head -c 32; }

echo "== operators"
kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f -
# Airflow chart repository stays outside --skip-operators so a fresh cloud runner can install Airflow.
helm repo add apache-airflow https://airflow.apache.org >/dev/null
if [ "$SKIP_OPERATORS" -eq 0 ]; then
  helm upgrade --install strimzi oci://quay.io/strimzi-helm/strimzi-kafka-operator --version "$STRIMZI" \
    -n strimzi --create-namespace --set "watchNamespaces={$NS}" --timeout 15m --wait
  helm repo add cnpg https://cloudnative-pg.github.io/charts >/dev/null
  helm repo add external-secrets https://charts.external-secrets.io >/dev/null
  helm repo update >/dev/null
  helm upgrade --install cnpg cnpg/cloudnative-pg --version "$CNPG" -n cnpg-system --create-namespace --timeout 15m --wait
  if [ "$ENV" != local ]; then
    helm upgrade --install external-secrets external-secrets/external-secrets --version "$ESO" \
      -n external-secrets --create-namespace --timeout 15m --wait
  fi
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
else
  helm repo update >/dev/null
fi

echo "== platform secrets (created one time, kept on later runs)"
secret pg-lakekeeper --type=kubernetes.io/basic-auth --from-literal=username=lakekeeper --from-literal=password="$(rand)"
secret pg-airflow --type=kubernetes.io/basic-auth --from-literal=username=airflow --from-literal=password="$(rand)"
get() { kubectl -n "$NS" get secret "$1" -o "jsonpath={.data.$2}" | base64 -d; }
PG=platform-pg-rw.$NS.svc:5432
secret lakekeeper \
  --from-literal=LAKEKEEPER__PG_ENCRYPTION_KEY="$(rand)" \
  --from-literal=LAKEKEEPER__PG_DATABASE_URL_READ="postgresql://lakekeeper:$(get pg-lakekeeper password)@$PG/lakekeeper" \
  --from-literal=LAKEKEEPER__PG_DATABASE_URL_WRITE="postgresql://lakekeeper:$(get pg-lakekeeper password)@$PG/lakekeeper"
secret airflow-metadata --from-literal=connection="postgresql+psycopg2://airflow:$(get pg-airflow password)@$PG/airflow"

if [ "$ENV" = local ]; then
  secret silo-root --from-literal=MINIO_ROOT_USER=govingest-root --from-literal=MINIO_ROOT_PASSWORD="$(rand)"
  export SILO_ROOT_USER SILO_ROOT_PASSWORD
  SILO_ROOT_USER="$(get silo-root MINIO_ROOT_USER)"; SILO_ROOT_PASSWORD="$(get silo-root MINIO_ROOT_PASSWORD)"
fi

echo "== Lakekeeper warehouses for $ENV"
tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT
for w in "$HERE/overlays/$ENV/warehouses/"*.json; do subst < "$w" > "$tmp/$(basename "$w")"; done
kubectl -n "$NS" create secret generic lakekeeper-warehouses --from-file="$tmp" --dry-run=client -o yaml | kubectl apply -f -

echo "== Debezium source settings"
kubectl -n "$NS" create configmap connect-sources --dry-run=client -o yaml \
  --from-literal=OMS_DB_HOST="${OMS_DB_HOST:-oms-db-rw.$NS.svc}" --from-literal=OMS_DB_PORT="${OMS_DB_PORT:-5432}" \
  | kubectl apply -f -
kubectl -n "$NS" get secret govingest-secrets >/dev/null 2>&1 || \
  kubectl -n "$NS" create secret generic govingest-secrets       # External Secrets fills it in the cloud

echo "== platform services"
kubectl kustomize --load-restrictor LoadRestrictionsNone "$HERE/overlays/$ENV" | subst | kubectl apply --server-side -f -
kubectl -n "$NS" wait cluster.postgresql.cnpg.io/platform-pg --for=condition=Ready --timeout=600s
kubectl -n "$NS" wait kafka/platform --for=condition=Ready --timeout=900s
kubectl -n "$NS" wait job/lakekeeper-migrate-v0-14-3 --for=condition=Complete --timeout=600s
kubectl -n "$NS" rollout status deploy/lakekeeper deploy/connect --timeout=600s
[ "$ENV" = local ] && kubectl -n "$NS" wait job/silo-buckets --for=condition=Complete --timeout=600s
kubectl -n "$NS" wait job/lakekeeper-setup --for=condition=Complete --timeout=600s

echo "== credentials for govingest pods"
kubectl -n "$NS" create secret generic govingest-platform-credentials --dry-run=client -o yaml \
  --from-literal=GOVINGEST_POSITION_DSN="$(get platform-pg-app uri)" \
  ${SILO_ROOT_USER:+--from-literal=AWS_ACCESS_KEY_ID="$SILO_ROOT_USER" --from-literal=AWS_SECRET_ACCESS_KEY="$SILO_ROOT_PASSWORD"} \
  | kubectl apply -f -

echo "== Airflow"
# Chart 1.22.0; airflow-values.yaml selects Airflow 3.4.1. The DAG ConfigMap is optional until the app deploy.
if ! helm upgrade --install airflow apache-airflow/airflow --version "$AIRFLOW" -n "$NS" \
  -f "$HERE/../helm/airflow-values.yaml" --timeout 15m --wait; then
  echo "install.sh: the Airflow Helm release did not become ready. PVC state and events follow." >&2
  kubectl -n "$NS" get pvc >&2 || true
  kubectl -n "$NS" get events --field-selector involvedObject.kind=PersistentVolumeClaim >&2 || true
  exit 1
fi
echo "platform ready in namespace $NS ($ENV)"
