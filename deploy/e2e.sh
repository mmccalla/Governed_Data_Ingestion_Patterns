#!/usr/bin/env bash
# End-to-end run on a local Kubernetes cluster (kind): the same steps on a laptop and in CI.
#   1 build the images   2 platform   3 source systems   4 deploy the assembled app   5 sources send data
#   6 Airflow runs every DAG   7 every pipeline has a published, evidenced run
# Needs docker, kind, kubectl, helm and envsubst.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; cd "$ROOT"
NS=govingest
IMAGE=govingest:e2e
PIPELINES=supplier-prices-p1,crm-accounts-p2,payment-events-p3,store-orders-p4,partner-sales-p5
step() { printf '\n######## %s\n' "$*"; }

step "1 images"
docker build -q -t "$IMAGE" --target runtime .
docker build -q -t govingest-test:e2e --target test --build-arg LOCK=requirements-dev.lock .
kind get clusters | grep -qx govingest || kind create cluster --config deploy/kind/cluster.yaml --wait 120s
kind load docker-image "$IMAGE" govingest-test:e2e --name govingest

step "2 platform"
deploy/platform/install.sh local

step "3 source systems and their secrets"
keys="$(mktemp -d)"; trap 'rm -rf "$keys"' EXIT
docker run --rm -u "$(id -u)" -v "$keys:/out" govingest-test:e2e python -m sim host-key \
  --private /out/host_key --known-hosts /out/known_hosts --host sftp-suppliers.govingest --port 2222
kubectl -n "$NS" create secret generic sftp-host-key --from-file=host_key="$keys/host_key" --dry-run=client -o yaml | kubectl apply -f -
kubectl kustomize deploy/demo | kubectl apply --server-side -f -
kubectl -n "$NS" wait cluster.postgresql.cnpg.io/oms-db --for=condition=Ready --timeout=600s
rand() { head -c 32 /dev/urandom | base64 | tr -dc 'A-Za-z0-9' | head -c 32; }
kubectl -n "$NS" create secret generic govingest-secrets --dry-run=client -o yaml \
  --from-literal=prod.platform.tokenisation-key="$(rand)" \
  --from-literal=prod.crm.api-client=local-dev-secret \
  --from-literal=prod.payments.webhook-current="$(rand)" \
  --from-literal=prod.payments.webhook-next="$(rand)" \
  --from-literal=prod.oms.replication="$(kubectl -n "$NS" get secret oms-db-app -o jsonpath='{.data.password}' | base64 -d)" \
  --from-literal=prod.suppliers.sftp=sftp-test-password \
  --from-file=prod.suppliers.sftp-host-key="$keys/known_hosts" | kubectl apply -f -
kubectl -n "$NS" rollout restart deploy/connect && kubectl -n "$NS" rollout status deploy/connect --timeout=300s
kubectl -n "$NS" rollout status deploy/sftp-suppliers deploy/crm-api --timeout=300s

step "4 deploy the assembled application"
deploy/app/deploy.sh local "$IMAGE"
kubectl -n "$NS" wait job -l app.kubernetes.io/part-of=govingest --for=condition=Complete --timeout=600s

step "5 sources send data"
kubectl kustomize deploy/demo/jobs | kubectl apply -f -
kubectl -n "$NS" wait job/demo-send-webhooks job/demo-seed-partner --for=condition=Complete --timeout=600s
kubectl -n "$NS" logs job/demo-send-webhooks
# GET /management/v1/warehouse is the same call as deploy/platform/base/lakekeeper.yaml.
# kubectl get --raw uses the API server proxy to the Lakekeeper Service.
warehouses="$(kubectl get --raw "/api/v1/namespaces/${NS}/services/lakekeeper:http/proxy/management/v1/warehouse")"
if ! printf '%s\n' "$warehouses" | grep -q '"name":"partner"'; then
  echo "warehouse partner does not exist" >&2
  exit 1
fi

step "6 Airflow runs every DAG"
kubectl -n "$NS" rollout status statefulset/airflow-scheduler deploy/airflow-dag-processor --timeout=600s
af() { kubectl -n "$NS" exec statefulset/airflow-scheduler -c scheduler -- airflow "$@"; }   # LocalExecutor: StatefulSet
for p in ${PIPELINES//,/ }; do af dags unpause "$p" >/dev/null; af dags trigger "$p" >/dev/null; done

step "7 every pipeline has a published run with evidence"
report() { kubectl -n "$NS" run "report-$RANDOM" --rm -i --restart=Never --quiet --image="$IMAGE" \
  --overrides='{"spec":{"serviceAccountName":"govingest-runner","securityContext":{"runAsNonRoot":true,"runAsUser":10001},"containers":[{"name":"r","image":"'"$IMAGE"'","args":'"$1"',"envFrom":[{"configMapRef":{"name":"govingest-platform"}},{"secretRef":{"name":"govingest-platform-credentials"}}]}]}}'; }
for i in $(seq 1 60); do
  if report '["report","--require-published","'"$PIPELINES"'"]' > /tmp/govingest-report.txt 2>&1; then break; fi
  if [ "$i" = 60 ]; then
    cat /tmp/govingest-report.txt
    for p in ${PIPELINES//,/ }; do af dags list-runs "$p" -o table 2>/dev/null | tail -5 || true; done
    exit 1
  fi
  sleep 20
done
cat /tmp/govingest-report.txt
OUT="${E2E_OUT:-$ROOT/dist/e2e}"; mkdir -p "$OUT"
cp /tmp/govingest-report.txt "$OUT/report.txt"
report '["verify-evidence"]' | tee "$OUT/verify-evidence.txt"
for p in ${PIPELINES//,/ }; do report '["show-run","'"$p"'"]' > "$OUT/run-$p.json"; done
echo "######## evidence for one run (crm-accounts-p2)"; cat "$OUT/run-crm-accounts-p2.json"
kubectl -n "$NS" get pods -o wide > "$OUT/pods.txt"
for p in ${PIPELINES//,/ }; do af dags list-runs "$p" -o json > "$OUT/airflow-runs-$p.json" 2>/dev/null || true; done
echo "E2E PASSED"
