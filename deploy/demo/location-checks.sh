#!/usr/bin/env bash
# Google Cloud only: the storage locations are real, and a wrong location stops the pipelines (D31, T7).
# deploy/gcp-live-test.sh runs it after deploy/e2e.sh and sets NS, IMAGE and OUT. It reads metadata only.
# It sends the project logs to the global log bucket for a short time and always puts the setting back.
set -euo pipefail
: "${NS:?}" "${IMAGE:?}" "${OUT:?}"
cd "$(dirname "$0")/../.."
. deploy/demo/task.sh
set -a; . deploy/env/gcp.env; set +a
RUN='[run, products/buying/supplier-costs/supplier_prices.pipeline.yaml]'
LOGS="logging.googleapis.com/projects/$GCP_PROJECT/locations"
send_logs_to() { gcloud logging sinks update _Default "$LOGS/$1" --project="$GCP_PROJECT" --quiet; }

kubectl -n "$NS" get configmap govingest-locations -o jsonpath='{.data.locations\.json}' | tee "$OUT/locations.json"
gcloud storage ls --long --recursive "gs://$BACKUP_BUCKET/platform-pg/" > "$OUT/backup-objects.txt"
expect "$OUT/backup-objects.txt" 'data\.tar'
expect "$OUT/backup-objects.txt" '/wals/'
gcloud logging read "resource.type=k8s_container AND resource.labels.namespace_name=$NS" --project="$GCP_PROJECT" \
  --bucket=govingest --location="$CLOUD_REGION" --view=_AllLogs --limit=20 \
  --format='value(timestamp,resource.labels.container_name)' > "$OUT/regional-logs.txt"
expect "$OUT/regional-logs.txt" '^20'

task location-good "$RUN" | tee "$OUT/location-good.json"
trap 'send_logs_to "$CLOUD_REGION/buckets/govingest"' EXIT
send_logs_to global/buckets/_Default
if deploy/app/check-locations.py gcp > "$OUT/location-wrong.txt" 2>&1; then
  echo "FAIL: the check accepted a global log bucket" >&2; exit 1
fi
expect "$OUT/location-wrong.txt" '^WRONG +logs +global'
if task location-denied "$RUN" > "$OUT/location-denied.json"; then
  echo "FAIL: a pipeline ran without a location record" >&2; exit 1
fi
expect "$OUT/location-denied.json" 'residency admission denied'

send_logs_to "$CLOUD_REGION/buckets/govingest"
deploy/app/check-locations.py gcp | tee "$OUT/location-restored.txt"
task location-again "$RUN" | tee "$OUT/location-again.json"
echo "location checks passed"
