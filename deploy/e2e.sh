#!/usr/bin/env bash
# End-to-end run: the same steps on a laptop, in CI and in the cloud.
#   deploy/e2e.sh                                       # kind on a laptop or in CI
#   IMAGE=<digest> TEST_IMAGE=<digest> deploy/e2e.sh gcp # the cluster of kubectl; deploy/gcp-live-test.sh prepares it
#   1 build the images   2 platform   3 source systems   4 deploy the assembled app   5 sources send data
#   6 Airflow runs every DAG   7 every pipeline has a published, evidenced run
# Needs docker, kind, kubectl, helm and envsubst.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; cd "$ROOT"
NS=govingest
ENV="${1:-local}"
case "$ENV" in
  local) IMAGE=govingest:e2e TEST_IMAGE=govingest-test:e2e ;;
  gcp) : "${IMAGE:?set the digest of the runtime image}" "${TEST_IMAGE:?set the digest of the test image}" ;;
  *) echo "usage: e2e.sh [local|gcp]" >&2; exit 2 ;;
esac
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
if [ "$ENV" = local ]; then
  docker build -q -t "$IMAGE" --target runtime .
  docker build -q -t "$TEST_IMAGE" --target test --build-arg LOCK=requirements-dev.lock .
  kind get clusters | grep -qx govingest || kind create cluster --config deploy/kind/cluster.yaml --wait 120s
  kind load docker-image "$IMAGE" "$TEST_IMAGE" --name govingest
fi

step "2 platform"
deploy/platform/install.sh "$ENV"

step "3 source systems and their secrets"
# One folder holds each secret value one time. No value goes to the screen.
keys="$(mktemp -d)"; trap 'rm -rf "$keys"' EXIT
mkdir "$keys/values"
put() { cat > "$keys/values/$1" ; }
rand() { head -c 32 /dev/urandom | base64 | tr -dc 'A-Za-z0-9' | head -c 32; }
docker run --rm -u "$(id -u)" -v "$keys:/out" "$TEST_IMAGE" python -m sim host-key \
  --private /out/host_key --known-hosts /out/known_hosts --host sftp-suppliers.govingest --port 2222
put prod.suppliers.sftp-host-key < "$keys/known_hosts"
rand | put prod.platform.tokenisation-key
rand | put prod.crm.api-client
rand | put prod.payments.webhook-current
rand | put prod.payments.webhook-next
rand | put prod.oms.replication
rand | put prod.suppliers.sftp
kubectl -n "$NS" create secret generic sftp-host-key --from-file=host_key="$keys/host_key" --dry-run=client -o yaml | kubectl apply -f -
if [ "$ENV" = local ]; then
  kubectl -n "$NS" create secret generic govingest-secrets --from-file="$keys/values" --dry-run=client -o yaml | kubectl apply -f -
  kubectl -n "$NS" create secret generic pg-oms-replication --type=kubernetes.io/basic-auth \
    --from-literal=username=govingest_replication --from-file=password="$keys/values/prod.oms.replication" \
    --dry-run=client -o yaml | kubectl apply -f -
  kubectl -n "$NS" label secret pg-oms-replication cnpg.io/reload=true --overwrite
else
  # The cloud secret manager is the source of truth. External Secrets copies the values into the cluster.
  set -a; . "deploy/env/$ENV.env"; set +a
  for f in "$keys/values/"*; do
    name="$(basename "$f")"
    gcloud secrets versions add "govingest-${name//./-}" --data-file="$f" --project="$GCP_PROJECT" >/dev/null
  done
  envsubst < "deploy/app/overlays/$ENV/external-secrets.yaml" | kubectl -n "$NS" apply --server-side -f -
  kubectl kustomize build/external-secret | kubectl -n "$NS" apply --server-side -f -
  kubectl kustomize "deploy/demo/overlays/$ENV" | kubectl apply --server-side -f -
  kubectl -n "$NS" wait externalsecret/govingest-secrets externalsecret/pg-oms-replication --for=condition=Ready --timeout=300s
fi
demo() { kubectl kustomize "$1" | sed "s|govingest-test:e2e|${TEST_IMAGE}|"; }
demo deploy/demo | kubectl apply --server-side -f -
kubectl -n "$NS" wait cluster.postgresql.cnpg.io/oms-db --for=condition=Ready --timeout=600s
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
deploy/app/deploy.sh "$ENV" "$IMAGE"

step "5 sources send data"
demo deploy/demo/jobs | kubectl apply -f -
kubectl -n "$NS" wait job/demo-send-webhooks job/demo-seed-partner --for=condition=Complete --timeout=600s
kubectl -n "$NS" logs job/demo-send-webhooks
# GET /management/v1/warehouse is the same call as deploy/platform/base/lakekeeper.yaml.
# kubectl get --raw uses the API server proxy to the Lakekeeper Service.
warehouses="$(pod_run lakekeeper-check --quiet \
  --labels=app.kubernetes.io/name=govingest-runner --image="$IMAGE" \
  --overrides='{"spec":{"serviceAccountName":"govingest-runner","containers":[{"name":"c","image":"'"$IMAGE"'","command":["python","-c","import os,urllib.request; t=open(\"/var/run/secrets/kubernetes.io/serviceaccount/token\").read().strip(); r=urllib.request.Request(\"http://lakekeeper:8181/management/v1/warehouse\", headers={\"Authorization\":\"Bearer \"+t}); print(urllib.request.urlopen(r).read().decode())"],"volumeMounts":[{"name":"locations","mountPath":"/var/run/govingest/locations","readOnly":true},{"name":"tok","mountPath":"/var/run/secrets/kubernetes.io/serviceaccount","readOnly":true}]}],"volumes":[{"name":"locations","configMap":{"name":"govingest-locations","optional":true}},{"name":"tok","projected":{"sources":[{"serviceAccountToken":{"path":"token","expirationSeconds":3600,"audience":"https://kubernetes.default.svc"}}]}}]}}')"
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
  --overrides='{"spec":{"serviceAccountName":"govingest-runner","securityContext":{"runAsNonRoot":true,"runAsUser":10001},"containers":[{"name":"r","image":"'"$IMAGE"'","args":'"$1"',"envFrom":[{"configMapRef":{"name":"govingest-platform"}},{"secretRef":{"name":"govingest-platform-credentials"}}],"env":[{"name":"GOVINGEST_LAKEKEEPER_TOKEN_FILE","value":"/var/run/secrets/lakekeeper/token"}],"volumeMounts":[{"name":"locations","mountPath":"/var/run/govingest/locations","readOnly":true},{"name":"tok","mountPath":"/var/run/secrets/lakekeeper","readOnly":true}]}],"volumes":[{"name":"locations","configMap":{"name":"govingest-locations","optional":true}},{"name":"tok","projected":{"sources":[{"serviceAccountToken":{"path":"token","expirationSeconds":3600,"audience":"https://kubernetes.default.svc"}}]}}]}}'; }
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
report '["verify-evidence","--database-anchor"]' | tee "$OUT/verify-evidence.txt"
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
pod_run reject-send --quiet --image="$TEST_IMAGE" \
  --labels=app.kubernetes.io/name=govingest-runner \
  --overrides='{"spec":{"securityContext":{"runAsNonRoot":true,"runAsUser":10001},"containers":[{"name":"s","image":"'"$TEST_IMAGE"'","args":["python","-m","sim","send-invalid-webhooks","--url","http://receiver-payment-events-p3:8443/hooks/payments","--secret-file","/secrets/prod.payments.webhook-current","--count","5"],"volumeMounts":[{"name":"secrets","mountPath":"/secrets","readOnly":true}]}],"volumes":[{"name":"secrets","secret":{"secretName":"govingest-secrets"}}]}}' \
  | tee "$OUT/reject-webhook.txt"
# Run P3 and expect exit code 1 (publish denied).
set +e
pod_run reject-run --quiet --image="$IMAGE" \
  --labels=app.kubernetes.io/name=govingest-runner \
  --overrides='{"spec":{"serviceAccountName":"govingest-runner","securityContext":{"runAsNonRoot":true,"runAsUser":10001,"readOnlyRootFilesystem":true},"containers":[{"name":"r","image":"'"$IMAGE"'","args":["run","products/payments/payment-status/payment_events.pipeline.yaml"],"envFrom":[{"configMapRef":{"name":"govingest-platform"}},{"secretRef":{"name":"govingest-platform-credentials"}}],"env":[{"name":"GOVINGEST_LAKEKEEPER_TOKEN_FILE","value":"/var/run/secrets/lakekeeper/token"}],"volumeMounts":[{"name":"secrets","mountPath":"/var/run/secrets/govingest","readOnly":true},{"name":"tmp","mountPath":"/tmp"},{"name":"locations","mountPath":"/var/run/govingest/locations","readOnly":true},{"name":"tok","mountPath":"/var/run/secrets/lakekeeper","readOnly":true}]}],"volumes":[{"name":"secrets","secret":{"secretName":"govingest-secrets"}},{"name":"locations","configMap":{"name":"govingest-locations","optional":true}},{"name":"tmp","emptyDir":{}},{"name":"tok","projected":{"sources":[{"serviceAccountToken":{"path":"token","expirationSeconds":3600,"audience":"https://kubernetes.default.svc"}}]}}]}}' \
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

step "9 a bad supplier file and an erasure"
NS="$NS" IMAGE="$IMAGE" OUT="$OUT" deploy/demo/extra-checks.sh

step "10 OPA decision log cross-check"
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
  --overrides='{"spec":{"serviceAccountName":"govingest-runner","securityContext":{"runAsNonRoot":true,"runAsUser":10001},"containers":[{"name":"r","image":"'"$IMAGE"'","args":["verify-opa-decisions","--log-file","/opa-logs/opa-decision-logs.jsonl","--require-server-decisions"],"envFrom":[{"configMapRef":{"name":"govingest-platform"}},{"secretRef":{"name":"govingest-platform-credentials"}}],"env":[{"name":"GOVINGEST_LAKEKEEPER_TOKEN_FILE","value":"/var/run/secrets/lakekeeper/token"}],"volumeMounts":[{"name":"locations","mountPath":"/var/run/govingest/locations","readOnly":true},{"name":"tok","mountPath":"/var/run/secrets/lakekeeper","readOnly":true},{"name":"opa-logs","mountPath":"/opa-logs","readOnly":true}]}],"volumes":[{"name":"locations","configMap":{"name":"govingest-locations","optional":true}},{"name":"tok","projected":{"sources":[{"serviceAccountToken":{"path":"token","expirationSeconds":3600,"audience":"https://kubernetes.default.svc"}}]}},{"name":"opa-logs","configMap":{"name":"govingest-opa-decision-logs"}}]}}' \
  | tee "$OUT/verify-opa-decisions.txt"

step "11 a backup of the platform database gives the ledger back"
if [ "$ENV" = local ]; then
  # Resume the schedules paused by earlier fault injections. Leave P4 and P5 running.
  for p in supplier-prices-p1 crm-accounts-p2 payment-events-p3; do af dags unpause "$p" >/dev/null; done
  NS="$NS" OUT="$OUT" deploy/demo/restore-check.sh kind
  report '["verify-data","--pipelines","store-orders-p4","--expected-rows","store-orders-p4=501"]' | tee "$OUT/restore-p4.txt"
else
  NS="$NS" OUT="$OUT" deploy/demo/restore-check.sh
fi

echo "E2E PASSED"
