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
CURL_IMAGE=curlimages/curl:8.15.0@sha256:4026b29997dc7c823b51c164b71e2b51e0fd95cce4601f78202c513d97da2922
# kubectl run --rm -i can lose stdout when the container exits before attach. Create the pod, wait, then read logs.
pod_run() {
  local name="$1"; shift
  kubectl -n "$NS" delete pod "$name" --ignore-not-found --wait=true >/dev/null
  kubectl -n "$NS" run "$name" --restart=Never "$@" >/dev/null
  local phase=""
  for _ in $(seq 1 180); do
    phase="$(kubectl -n "$NS" get pod "$name" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
    case "$phase" in Succeeded|Failed) break ;; esac
    sleep 1
  done
  kubectl -n "$NS" logs "$name" --all-containers || true
  local rc
  rc="$(kubectl -n "$NS" get pod "$name" -o jsonpath='{.status.containerStatuses[0].state.terminated.exitCode}')"
  kubectl -n "$NS" delete pod "$name" --wait=false >/dev/null
  return "${rc:-1}"
}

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
rand() { head -c 32 /dev/urandom | base64 | tr -dc 'A-Za-z0-9' | head -c 32; }
kubectl kustomize deploy/demo | kubectl apply --server-side -f -
# CloudNativePG reserves Secret oms-db-replication for the streaming_replica TLS certificate.
# Move that TLS Secret before the password Secret uses the required name.
NS="$NS" deploy/demo/prepare-oms-db-replication.sh
# Local kind parity: create the password Secret before oms-db reconciles managed roles.
# The password matches prod.oms.replication in govingest-secrets. Do not read oms-db-app.
oms_replication_password="$(rand)"
kubectl -n "$NS" create secret generic oms-db-replication --type=kubernetes.io/basic-auth \
  --from-literal=username=govingest_replication \
  --from-literal=password="$oms_replication_password" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n "$NS" label secret oms-db-replication cnpg.io/reload=true --overwrite
kubectl -n "$NS" wait cluster.postgresql.cnpg.io/oms-db --for=condition=Ready --timeout=600s
kubectl -n "$NS" create secret generic govingest-secrets --dry-run=client -o yaml \
  --from-literal=prod.platform.tokenisation-key="$(rand)" \
  --from-literal=prod.crm.api-client=local-dev-secret \
  --from-literal=prod.payments.webhook-current="$(rand)" \
  --from-literal=prod.payments.webhook-next="$(rand)" \
  --from-literal=prod.oms.replication="$oms_replication_password" \
  --from-literal=prod.suppliers.sftp=sftp-test-password \
  --from-file=prod.suppliers.sftp-host-key="$keys/known_hosts" | kubectl apply -f -
# Bounded poll: wait until CloudNativePG reconciles govingest_replication.
NS="$NS" deploy/demo/wait-oms-db-role.sh
# Connect already runs from the platform install. Restart it so DirectoryConfigProvider
# reads the current govingest-secrets volume.
if kubectl -n "$NS" get deploy/connect >/dev/null 2>&1; then
  kubectl -n "$NS" rollout restart deploy/connect
  kubectl -n "$NS" rollout status deploy/connect --timeout=300s
fi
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
warehouses="$(pod_run lakekeeper-check --quiet \
  --labels=app.kubernetes.io/name=govingest-runner --image="$IMAGE" \
  --overrides='{"spec":{"serviceAccountName":"govingest-runner","containers":[{"name":"c","image":"'"$IMAGE"'","command":["python","-c","import os,urllib.request; t=open(\"/var/run/secrets/kubernetes.io/serviceaccount/token\").read().strip(); r=urllib.request.Request(\"http://lakekeeper:8181/management/v1/warehouse\", headers={\"Authorization\":\"Bearer \"+t}); print(urllib.request.urlopen(r).read().decode())"],"volumeMounts":[{"name":"tok","mountPath":"/var/run/secrets/kubernetes.io/serviceaccount","readOnly":true}]}],"volumes":[{"name":"tok","projected":{"sources":[{"serviceAccountToken":{"path":"token","expirationSeconds":3600,"audience":"https://kubernetes.default.svc"}}]}}]}}')"
if ! printf '%s\n' "$warehouses" | grep -q '"name":"partner"'; then
  echo "warehouse partner does not exist" >&2
  exit 1
fi
# Scenario 8: an unauthenticated request to Lakekeeper must fail.
unauth_code="$(pod_run lakekeeper-unauth --quiet \
  --labels=app.kubernetes.io/name=govingest-runner --image="$CURL_IMAGE" \
  --command -- curl -sS -o /dev/null -w '%{http_code}' http://lakekeeper:8181/management/v1/warehouse || true)"
if [ "$unauth_code" != 401 ] && [ "$unauth_code" != 403 ]; then
  echo "FAIL: unauthenticated Lakekeeper request returned ${unauth_code}, expected 401 or 403" >&2
  exit 1
fi
echo "unauthenticated Lakekeeper request: ${unauth_code}"

step "6 Airflow runs every DAG"
kubectl -n "$NS" rollout status statefulset/airflow-scheduler deploy/airflow-dag-processor --timeout=600s
af() { kubectl -n "$NS" exec statefulset/airflow-scheduler -c scheduler -- airflow "$@"; }   # LocalExecutor: StatefulSet
for p in ${PIPELINES//,/ }; do
  for i in $(seq 1 60); do
    if af dags details "$p" >/dev/null 2>&1; then break; fi
    if [ "$i" = 60 ]; then
      echo "DAG $p did not appear in Airflow" >&2
      af dags list || true
      exit 1
    fi
    sleep 5
  done
  af dags unpause "$p" >/dev/null
  af dags trigger "$p" >/dev/null
done

step "7 every pipeline has a published run with evidence"
report() { pod_run "report-$RANDOM" --quiet --image="$IMAGE" \
  --labels=app.kubernetes.io/name=govingest-runner \
  --overrides='{"spec":{"serviceAccountName":"govingest-runner","securityContext":{"runAsNonRoot":true,"runAsUser":10001},"containers":[{"name":"r","image":"'"$IMAGE"'","args":'"$1"',"envFrom":[{"configMapRef":{"name":"govingest-platform"}},{"secretRef":{"name":"govingest-platform-credentials"}}],"env":[{"name":"GOVINGEST_LAKEKEEPER_TOKEN_FILE","value":"/var/run/secrets/lakekeeper/token"}],"volumeMounts":[{"name":"tok","mountPath":"/var/run/secrets/lakekeeper","readOnly":true}]}],"volumes":[{"name":"tok","projected":{"sources":[{"serviceAccountToken":{"path":"token","expirationSeconds":3600,"audience":"https://kubernetes.default.svc"}}]}}]}}'; }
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
# Gap 1: verify-data checks row counts, primary keys, protection controls, and quality rules.
report '["verify-data","--expected-rows","supplier-prices-p1=430,crm-accounts-p2=1203,payment-events-p3=300,store-orders-p4=500,partner-sales-p5=300","--expected-received","payment-events-p3=301"]' | tee "$OUT/verify-data.txt"
for p in ${PIPELINES//,/ }; do report '["show-run","'"$p"'"]' > "$OUT/run-$p.json"; done
echo "######## evidence for one run (crm-accounts-p2)"; cat "$OUT/run-crm-accounts-p2.json"
kubectl -n "$NS" get pods -o wide > "$OUT/pods.txt"
for p in ${PIPELINES//,/ }; do af dags list-runs "$p" -o json > "$OUT/airflow-runs-$p.json" 2>/dev/null || true; done

step "8 live reject, quarantine, and OPA denial check"
# Pause P3 and drain any active task pod.
af dags pause payment-events-p3 >/dev/null
kubectl -n "$NS" wait --for=delete pod -l govingest/pipeline=payment-events-p3 --timeout=120s 2>/dev/null || true
# Send invalid webhooks: one bad signature (must return 401) and 5 validly signed but invalid event_type.
pod_run reject-send --quiet --image=govingest-test:e2e \
  --labels=app.kubernetes.io/name=govingest-runner \
  --overrides='{"spec":{"securityContext":{"runAsNonRoot":true,"runAsUser":10001},"containers":[{"name":"s","image":"govingest-test:e2e","args":["python","-m","sim","send-invalid-webhooks","--url","http://receiver-payment-events-p3:8443/hooks/payments","--secret-file","/secrets/prod.payments.webhook-current","--count","5"],"volumeMounts":[{"name":"secrets","mountPath":"/secrets","readOnly":true}]}],"volumes":[{"name":"secrets","secret":{"secretName":"govingest-secrets"}}]}}' \
  | tee "$OUT/reject-webhook.txt"
# Run P3 and expect exit code 1 (publish denied).
set +e
pod_run reject-run --quiet --image="$IMAGE" \
  --labels=app.kubernetes.io/name=govingest-runner \
  --overrides='{"spec":{"serviceAccountName":"govingest-runner","securityContext":{"runAsNonRoot":true,"runAsUser":10001,"readOnlyRootFilesystem":true},"containers":[{"name":"r","image":"'"$IMAGE"'","args":["run","products/payments/payment-status/payment_events.pipeline.yaml"],"envFrom":[{"configMapRef":{"name":"govingest-platform"}},{"secretRef":{"name":"govingest-platform-credentials"}}],"env":[{"name":"GOVINGEST_LAKEKEEPER_TOKEN_FILE","value":"/var/run/secrets/lakekeeper/token"}],"volumeMounts":[{"name":"secrets","mountPath":"/var/run/secrets/govingest","readOnly":true},{"name":"tmp","mountPath":"/tmp"},{"name":"tok","mountPath":"/var/run/secrets/lakekeeper","readOnly":true}]}],"volumes":[{"name":"secrets","secret":{"secretName":"govingest-secrets"}},{"name":"tmp","emptyDir":{}},{"name":"tok","projected":{"sources":[{"serviceAccountToken":{"path":"token","expirationSeconds":3600,"audience":"https://kubernetes.default.svc"}}]}}]}}' \
  > "$OUT/reject-run-p3.json" 2>&1
rc=$?
set -e
if [ "$rc" -ne 1 ]; then
  echo "FAIL: reject run returned $rc, expected 1"
  cat "$OUT/reject-run-p3.json"
  exit 1
fi
echo "reject run: exit code $rc (expected 1)"
cat "$OUT/reject-run-p3.json"
# verify-reject checks quarantine, criterion T1, and trusted table row count.
report '["verify-reject","--pipeline","payment-events-p3","--expected-quarantined","5","--expected-failed-criterion","T1","--expected-event-type","payment.unknown","--expected-trusted-rows","300"]' | tee "$OUT/verify-reject.txt"

step "9 OPA decision log cross-check"
# Collect OPA logs from all replicas.
kubectl -n "$NS" logs -l app.kubernetes.io/name=opa --tail=-1 --max-log-requests=20 > "$OUT/opa-decision-logs.jsonl"
# Keep decision records only. verify-opa-decisions ignores other lines, and a ConfigMap must stay under 1 MiB.
grep '"decision_id"' "$OUT/opa-decision-logs.jsonl" > "$OUT/opa-decisions-only.jsonl"
bytes="$(wc -c < "$OUT/opa-decisions-only.jsonl")"
if [ "$bytes" -gt 900000 ]; then
  echo "FAIL: OPA decision log is $bytes bytes and exceeds the ConfigMap limit"
  exit 1
fi
kubectl -n "$NS" create configmap govingest-opa-decision-logs \
  --from-file=opa-decision-logs.jsonl="$OUT/opa-decisions-only.jsonl" \
  --dry-run=client -o yaml | kubectl apply -f -
# Mount the decision log as a file. kubectl run --overrides drops stdin, so --log-file - cannot read the log.
pod_run verify-opa --quiet --image="$IMAGE" \
  --labels=app.kubernetes.io/name=govingest-runner \
  --overrides='{"spec":{"serviceAccountName":"govingest-runner","securityContext":{"runAsNonRoot":true,"runAsUser":10001},"containers":[{"name":"r","image":"'"$IMAGE"'","args":["verify-opa-decisions","--log-file","/opa-logs/opa-decision-logs.jsonl","--require-server-decisions"],"envFrom":[{"configMapRef":{"name":"govingest-platform"}},{"secretRef":{"name":"govingest-platform-credentials"}}],"env":[{"name":"GOVINGEST_LAKEKEEPER_TOKEN_FILE","value":"/var/run/secrets/lakekeeper/token"}],"volumeMounts":[{"name":"tok","mountPath":"/var/run/secrets/lakekeeper","readOnly":true},{"name":"opa-logs","mountPath":"/opa-logs","readOnly":true}]}],"volumes":[{"name":"tok","projected":{"sources":[{"serviceAccountToken":{"path":"token","expirationSeconds":3600,"audience":"https://kubernetes.default.svc"}}]}},{"name":"opa-logs","configMap":{"name":"govingest-opa-decision-logs"}}]}}' \
  | tee "$OUT/verify-opa-decisions.txt"

echo "E2E PASSED"
