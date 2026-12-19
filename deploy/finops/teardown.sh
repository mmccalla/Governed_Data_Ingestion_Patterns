#!/usr/bin/env bash
# Idempotent teardown of one live test. The operator starts this script. There is no automatic exit trap.
#   deploy/finops/teardown.sh --project <id> --region <region> --tf-dir <dir> [--yes] [--evidence-copied] [--evidence-dir <dir>]
# A budget alert does not stop spending. Finish analysis, evidence capture and learnings, then run this script.
# The target test TTL is 1 hour. There is no automatic kill switch and no automatic exit trap.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
PROJECT=""
REGION=""
TFDIR=""
YES=0
EVIDENCE_COPIED=0
EVIDENCE_DIR=""
CLUSTER_NAME="govingest"
POLL_INTERVAL="${GOVINGEST_PVC_POLL_INTERVAL:-15}"
POLL_MAX="${GOVINGEST_PVC_POLL_MAX:-900}"
SOFT_DELETE_WAIT="${GOVINGEST_SOFT_DELETE_WAIT:-30}"

usage() {
  echo "usage: deploy/finops/teardown.sh --project <id> --region <region> --tf-dir <dir> [--yes] [--evidence-copied] [--evidence-dir <dir>]" >&2
}

while [ $# -gt 0 ]; do
  case "$1" in
    --project)
      [ $# -ge 2 ] || { echo "missing value for --project" >&2; exit 2; }
      PROJECT="$2"
      shift 2
      ;;
    --region)
      [ $# -ge 2 ] || { echo "missing value for --region" >&2; exit 2; }
      REGION="$2"
      shift 2
      ;;
    --tf-dir)
      [ $# -ge 2 ] || { echo "missing value for --tf-dir" >&2; exit 2; }
      TFDIR="$2"
      shift 2
      ;;
    --evidence-dir)
      [ $# -ge 2 ] || { echo "missing value for --evidence-dir" >&2; exit 2; }
      EVIDENCE_DIR="$2"
      shift 2
      ;;
    --yes)
      YES=1
      shift
      ;;
    --evidence-copied)
      EVIDENCE_COPIED=1
      shift
      ;;
    *)
      echo "unknown flag: $1" >&2
      usage
      exit 2
      ;;
  esac
done

if [ -z "$PROJECT" ] || [ -z "$REGION" ] || [ -z "$TFDIR" ]; then
  usage
  exit 2
fi
if [ ! -d "$TFDIR" ]; then
  echo "teardown: --tf-dir does not exist: $TFDIR" >&2
  exit 2
fi
if [ -z "$EVIDENCE_DIR" ]; then
  EVIDENCE_DIR="dist/finops-evidence"
fi

LANDING_BUCKET="${PROJECT}-govingest-landing"
EVIDENCE_BUCKET="${PROJECT}-govingest-evidence"
CLOUDBUILD_BUCKET="${PROJECT}_cloudbuild"

echo "teardown project=${PROJECT} region=${REGION} tf-dir=${TFDIR}"
echo "The script will remove live-test resources in this order:"
echo "1. Copy evidence if the operator has not copied it."
echo "2. Delete PVCs, or delete orphan pvc-* disks if the cluster does not answer."
echo "3. Clear an unlocked retention policy on landing. Keep evidence unless --evidence-copied is set."
echo "4. Run terraform destroy in ${TFDIR}."
echo "5. Delete the Cloud Build bucket if it stays."
echo "6. Run orphan-check.sh."
"$HERE/orphan-check.sh" --project "$PROJECT" --region "$REGION" || true

if [ "$YES" != 1 ]; then
  if [ ! -t 0 ]; then
    echo "teardown: no terminal is available. Type the project ID on a terminal, or pass --yes after you review the resources. Nothing was deleted." >&2
    exit 1
  fi
  printf 'Type the project ID to confirm teardown of %s: ' "$PROJECT"
  read -r typed
  if [ "$typed" != "$PROJECT" ]; then
    echo "teardown: the typed project ID is different. Nothing was deleted." >&2
    exit 1
  fi
fi

mkdir -p "$EVIDENCE_DIR"

cluster_answers() {
  kubectl get ns >/dev/null 2>&1
}

bucket_exists() {
  gcloud storage buckets describe "gs://$1" --project="$PROJECT" >/dev/null 2>&1
}

pvc_disk_list() {
  gcloud compute disks list --project="$PROJECT" --filter="name~'^pvc-'" --format='value(name,zone.basename())'
}

if cluster_answers; then
  kubectl -n govingest exec statefulset/airflow-scheduler -c scheduler -- airflow dags list -o json \
    > "$EVIDENCE_DIR/airflow-dags-list.json" || true
  kubectl get pods -A > "$EVIDENCE_DIR/pods.txt" || true
  kubectl get pvc -A > "$EVIDENCE_DIR/pvc.txt" || true
fi

if [ "$EVIDENCE_COPIED" != 1 ]; then
  if bucket_exists "$EVIDENCE_BUCKET"; then
    mkdir -p "$EVIDENCE_DIR/evidence-bucket"
    gcloud storage cp --recursive "gs://${EVIDENCE_BUCKET}/**" "$EVIDENCE_DIR/evidence-bucket/" --project="$PROJECT" || true
  fi
fi

if cluster_answers; then
  kubectl delete pvc --all -A --wait=false
  elapsed=0
  while :; do
    remaining="$(pvc_disk_list || true)"
    if [ -z "${remaining//[$'\n']/}" ]; then
      break
    fi
    if [ "$elapsed" -ge "$POLL_MAX" ]; then
      echo "teardown: pvc-* disks stay after the wait. Stop before terraform destroy." >&2
      printf '%s\n' "$remaining" >&2
      exit 1
    fi
    sleep "$POLL_INTERVAL"
    elapsed=$((elapsed + POLL_INTERVAL))
    if [ "$POLL_INTERVAL" -eq 0 ]; then
      elapsed=$((POLL_MAX + 1))
    fi
  done
else
  while read -r disk zone; do
    [ -z "$disk" ] && continue
    [ -z "$zone" ] && continue
    case "$zone" in
      "${REGION}-"*)
        gcloud compute disks delete "$disk" --zone="$zone" --project="$PROJECT" --quiet
        ;;
    esac
  done <<< "$(pvc_disk_list || true)"
fi

clear_retention_if_unlocked() {
  local bucket="$1" period locked
  if ! bucket_exists "$bucket"; then
    return 0
  fi
  period="$(gcloud storage buckets describe "gs://${bucket}" --project="$PROJECT" --format='value(retention_policy.retentionPeriod)')"
  if [ -z "$period" ]; then
    return 0
  fi
  locked="$(gcloud storage buckets describe "gs://${bucket}" --project="$PROJECT" --format='value(retention_policy.isLocked)')"
  case "$locked" in
    True)
      echo "teardown: the retention policy on ${bucket} is locked. The script does not change a locked policy." >&2
      exit 1
      ;;
  esac
  if [ "$locked" != "False" ]; then
    echo "teardown: the lock state of the retention policy on ${bucket} is not clear (value: '${locked}'). The script stops." >&2
    exit 1
  fi
  gcloud storage buckets update "gs://${bucket}" --clear-retention-period --project="$PROJECT"
}

clear_retention_if_unlocked "$LANDING_BUCKET"

if [ "$EVIDENCE_COPIED" = 1 ]; then
  clear_retention_if_unlocked "$EVIDENCE_BUCKET"
else
  echo "teardown: keep ${EVIDENCE_BUCKET} because --evidence-copied is absent."
fi

if bucket_exists "$EVIDENCE_BUCKET" && [ "$EVIDENCE_COPIED" != 1 ]; then
  echo "teardown: terraform destroy can fail while ${EVIDENCE_BUCKET} keeps its retention policy."
fi

if protection="$(gcloud container clusters describe "$CLUSTER_NAME" --project="$PROJECT" --location="$REGION" --format='value(deletionProtection)' 2>/dev/null)"; then
  protection="$(printf '%s' "$protection" | tr -d '[:space:]')"
  if [ "$protection" = "True" ] || [ "$protection" = "true" ]; then
    echo "teardown: the cluster has deletion_protection = true. Set deletion_protection = false in the test Terraform copy. Do not change the repository value." >&2
    exit 1
  fi
fi

terraform -chdir="$TFDIR" destroy -input=false -auto-approve

if bucket_exists "$CLOUDBUILD_BUCKET"; then
  gcloud storage buckets update "gs://${CLOUDBUILD_BUCKET}" --soft-delete-duration=0 --project="$PROJECT"
  sleep "$SOFT_DELETE_WAIT"
  gcloud storage rm --recursive "gs://${CLOUDBUILD_BUCKET}" --project="$PROJECT"
fi

"$HERE/orphan-check.sh" --project "$PROJECT" --region "$REGION"
