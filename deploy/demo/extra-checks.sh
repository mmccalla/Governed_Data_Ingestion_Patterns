#!/usr/bin/env bash
# Step 10 of deploy/e2e.sh: one bad supplier file does not stop the good file, and an erasure leaves evidence.
# deploy/e2e.sh sets NS, IMAGE and OUT. The script reads no secret value.
set -euo pipefail
: "${NS:?}" "${IMAGE:?}" "${OUT:?}"

# Run one govingest command in a pod with the identity and the settings of a pipeline task.
task() {
  local name="$1" args="$2" phase=""
  kubectl -n "$NS" delete pod "$name" --ignore-not-found --wait=true >/dev/null
  kubectl -n "$NS" apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata: {name: $name, labels: {app.kubernetes.io/name: govingest-runner}}
spec:
  serviceAccountName: govingest-runner
  restartPolicy: Never
  securityContext: {runAsNonRoot: true, runAsUser: 10001}
  containers:
    - name: task
      image: $IMAGE
      args: $args
      envFrom: [{configMapRef: {name: govingest-platform}}, {secretRef: {name: govingest-platform-credentials}}]
      env: [{name: GOVINGEST_LAKEKEEPER_TOKEN_FILE, value: /var/run/secrets/lakekeeper/token}]
      volumeMounts:
        - {name: secrets, mountPath: /var/run/secrets/govingest, readOnly: true}
        - {name: tmp, mountPath: /tmp}
        - {name: locations, mountPath: /var/run/govingest/locations, readOnly: true}
        - {name: token, mountPath: /var/run/secrets/lakekeeper, readOnly: true}
  volumes:
    - {name: secrets, secret: {secretName: govingest-secrets}}
    - {name: tmp, emptyDir: {}}
    - {name: locations, configMap: {name: govingest-locations, optional: true}}
    - name: token
      projected:
        sources:
          - serviceAccountToken: {path: token, expirationSeconds: 3600, audience: "https://kubernetes.default.svc"}
EOF
  for _ in $(seq 1 180); do
    phase="$(kubectl -n "$NS" get pod "$name" -o jsonpath='{.status.phase}')"
    case "$phase" in Succeeded|Failed) break ;; esac
    sleep 1
  done
  kubectl -n "$NS" logs "$name"
  [ "$phase" = Succeeded ]
}
expect() { grep -Eq "$2" "$1" || { echo "FAIL: $1 does not contain: $2" >&2; exit 1; }; }

# A scheduled run would read the new files first.
af() { kubectl -n "$NS" exec statefulset/airflow-scheduler -c scheduler -- airflow "$@"; }
for p in supplier-prices-p1 crm-accounts-p2; do
  af dags pause "$p" >/dev/null
  kubectl -n "$NS" wait --for=delete pod -l "govingest/pipeline=$p" --timeout=120s 2>/dev/null || true
done

kubectl -n "$NS" exec deploy/sftp-suppliers -c sftp -- python -c '
from pathlib import Path
from sim import suppliers
suppliers.write_file(Path("/data"), "SUP003", "2026-11-09", suppliers.rows("SUP003", "2026-11-09", 50))
bad = suppliers.write_file(Path("/data"), "SUP004", "2026-11-09", suppliers.rows("SUP004", "2026-11-09", 50))
bad.write_bytes(b"this is not a gzip file")
'
task extra-bad-file '[run, products/buying/supplier-costs/supplier_prices.pipeline.yaml]' | tee "$OUT/bad-file.json"
expect "$OUT/bad-file.json" '"status": "published"'
expect "$OUT/bad-file.json" '"payloads_quarantined"'
expect "$OUT/bad-file.json" '"name": .*SUP004'
expect "$OUT/bad-file.json" '"reason": "not readable'

task extra-erase '[erase, products/crm/crm-accounts/accounts.pipeline.yaml, "[\"A00001\"]"]' | tee "$OUT/erase.json"
expect "$OUT/erase.json" '"status": "erasure_pending_retention"'
expect "$OUT/erase.json" '"rows_deleted": 1,'
expect "$OUT/erase.json" '"snapshots_left": 1,'
if grep -q A00001 "$OUT/erase.json"; then echo "FAIL: the erasure record holds the key" >&2; exit 1; fi

task extra-verify-data '[verify-data, --pipelines, "supplier-prices-p1,crm-accounts-p2", --expected-rows, "supplier-prices-p1=480,crm-accounts-p2=1202"]' \
  | tee "$OUT/verify-data-after-erase.txt"
task extra-verify-evidence '[verify-evidence, --database-anchor]' | tee "$OUT/verify-evidence-after-erase.txt"
echo "extra checks passed"
