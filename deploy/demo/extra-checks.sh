#!/usr/bin/env bash
# Step 10 of deploy/e2e.sh: one bad supplier file does not stop the good file, and an erasure leaves evidence.
# deploy/e2e.sh sets NS, IMAGE and OUT. The script reads no secret value.
set -euo pipefail
: "${NS:?}" "${IMAGE:?}" "${OUT:?}"

. "$(dirname "$0")/task.sh"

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
expect "$OUT/erase.json" '"release_restored": true'
task extra-release '[released-snapshot, products/crm/crm-accounts/accounts.pipeline.yaml]' > "$OUT/released.json"
python3 - "$OUT" <<'CHECK'
import json, pathlib, sys
out = pathlib.Path(sys.argv[1])
if json.loads((out / "erase.json").read_text())["current_snapshot"] != json.loads(
        (out / "released.json").read_text())["snapshot_id"]:
    raise SystemExit("erased snapshot is not the committed release")
CHECK
expect "$OUT/erase.json" '"rows_deleted": 1,'
expect "$OUT/erase.json" '"snapshots_left": 1,'
if grep -q A00001 "$OUT/erase.json"; then echo "FAIL: the erasure record holds the key" >&2; exit 1; fi

task extra-verify-data '[verify-data, --pipelines, "supplier-prices-p1,crm-accounts-p2", --expected-rows, "supplier-prices-p1=480,crm-accounts-p2=1202"]' \
  | tee "$OUT/verify-data-after-erase.txt"
task extra-verify-evidence '[verify-evidence, --database-anchor]' | tee "$OUT/verify-evidence-after-erase.txt"
echo "extra checks passed"
