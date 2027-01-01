#!/usr/bin/env bash
# Idempotent teardown of one live test. The operator starts this script. There is no automatic exit trap.
#   deploy/finops/teardown.sh --project <id> --region <region> --tf-dir <dir> [--yes] [--evidence-copied] [--evidence-dir <dir>]
# A budget alert does not stop spending. Start this script 60 minutes after terraform apply starts, or earlier.
# The project must be clean after 90 minutes (docs/finops.md). There is no automatic kill switch and no automatic exit trap.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
PROJECT=""
REGION=""
TFDIR=""
YES=0
EVIDENCE_COPIED=0
EVIDENCE_DIR=""
CLUSTER_NAME="govingest"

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
echo "2. Clear an unlocked retention policy on landing. Keep evidence unless --evidence-copied is set."
echo "3. Run terraform destroy in ${TFDIR}."
echo "4. Delete remaining unattached pvc-* disks in the test region with a bounded wait."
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

# Check cluster connectivity once and print the mode.
if cluster_answers; then
  echo "teardown: mode=A (kubectl answers)"
  TEARDOWN_MODE="A"
else
  echo "teardown: mode=B (kubectl does not answer)"
  TEARDOWN_MODE="B"
fi

# Capture evidence (best effort).
if [ "$TEARDOWN_MODE" = "A" ]; then
  kubectl -n govingest exec statefulset/airflow-scheduler -c scheduler -- airflow dags list -o json \
    > "$EVIDENCE_DIR/airflow-dags-list.json" || true
  kubectl get pods -A > "$EVIDENCE_DIR/pods.txt" || true
  kubectl get pvc -A > "$EVIDENCE_DIR/pvc.txt" || true
fi

if [ "$EVIDENCE_COPIED" != 1 ]; then
  if gcloud storage buckets describe "gs://${EVIDENCE_BUCKET}" --project="$PROJECT" --format='value(name)' >/dev/null 2>&1; then
    mkdir -p "$EVIDENCE_DIR/evidence-bucket"
    gcloud storage cp --recursive "gs://${EVIDENCE_BUCKET}/**" "$EVIDENCE_DIR/evidence-bucket/" --project="$PROJECT" || true
  fi
fi

# Clear an unlocked retention policy on a bucket. Uses one describe call.
# Returns 0 if bucket is absent or has no retention policy or policy was cleared.
# Exits 1 if policy is locked, lock state is unknown, or a read error occurs.
clear_retention_if_unlocked() {
  local bucket="$1"
  local out="" rc=0 period="" locked=""

  out="$(gcloud storage buckets describe "gs://${bucket}" --project="$PROJECT" \
    --format='value[separator="|"](retention_policy.retentionPeriod,retention_policy.isLocked)' 2>&1)" || rc=$?

  if [ "$rc" -ne 0 ]; then
    # Check for not-found error (case-insensitive).
    if echo "$out" | grep -qiE '(not found|404)'; then
      return 0
    fi
    echo "teardown: cannot read bucket ${bucket}: ${out}" >&2
    exit 1
  fi

  # Split on pipe separator.
  IFS='|' read -r period locked <<< "$out"
  # Strip surrounding whitespace.
  period="$(echo "$period" | xargs)"
  locked="$(echo "$locked" | xargs)"

  if [ -z "$period" ]; then
    return 0
  fi

  case "$locked" in
    True|true)
      echo "teardown: the retention policy on ${bucket} is locked. The script does not change a locked policy." >&2
      exit 1
      ;;
    False|false|"")
      gcloud storage buckets update "gs://${bucket}" --clear-retention-period --project="$PROJECT"
      ;;
    *)
      echo "teardown: the lock state of the retention policy on ${bucket} is unexpected (value: '${locked}'). The script stops." >&2
      exit 1
      ;;
  esac
}

clear_retention_if_unlocked "$LANDING_BUCKET"

if [ "$EVIDENCE_COPIED" = 1 ]; then
  clear_retention_if_unlocked "$EVIDENCE_BUCKET"
else
  echo "teardown: keep ${EVIDENCE_BUCKET} because --evidence-copied is absent."
  echo "teardown: terraform destroy can stop while ${EVIDENCE_BUCKET} keeps its retention policy."
fi

# Check cluster deletion_protection safely.
cluster_list_out=""
cluster_list_rc=0
cluster_list_out="$(gcloud container clusters list --project="$PROJECT" --location="$REGION" \
  --format='value(name)' 2>&1)" || cluster_list_rc=$?

if [ "$cluster_list_rc" -ne 0 ]; then
  echo "teardown: cannot list clusters in ${REGION}: ${cluster_list_out}" >&2
  exit 1
fi

cluster_in_region=0
while IFS= read -r cluster_name_line; do
  [ -z "$cluster_name_line" ] && continue
  if [ "$cluster_name_line" = "$CLUSTER_NAME" ]; then
    cluster_in_region=1
    break
  fi
done <<< "$cluster_list_out"

if [ "$cluster_in_region" -eq 1 ]; then
  protection_out=""
  protection_rc=0
  protection_out="$(gcloud container clusters describe "$CLUSTER_NAME" --project="$PROJECT" \
    --location="$REGION" --format='value(deletionProtection)' 2>&1)" || protection_rc=$?
  if [ "$protection_rc" -ne 0 ]; then
    echo "teardown: cannot read cluster ${CLUSTER_NAME} deletion_protection: ${protection_out}" >&2
    exit 1
  fi
  protection="$(printf '%s' "$protection_out" | tr -d '[:space:]')"
  if [ "$protection" = "True" ] || [ "$protection" = "true" ]; then
    echo "teardown: the cluster has deletion_protection = true. Only a live test (live_test = true) can be deleted." >&2
    exit 1
  fi
fi

# Run terraform destroy and capture exit status.
# One failed connection to a Google API stops Terraform, but its state stays correct. Thus try three times.
tf_rc=0
for attempt in 1 2 3; do
  tf_rc=0
  terraform -chdir="$TFDIR" destroy -input=false -auto-approve || tf_rc=$?
  [ "$tf_rc" -ne 0 ] || break
  echo "teardown: terraform destroy attempt ${attempt} of 3 exited ${tf_rc}."
  [ "$attempt" = 3 ] || sleep "${GOVINGEST_TF_RETRY_WAIT:-10}"
done

# Delete regional pvc-* disks with bounded poll.
# wait_mode: "wait" for post-destroy, "once" for partial terraform destroy failure.
delete_regional_pvc_disks() {
  local wait_mode="$1"
  local elapsed=0
  local poll_max="${GOVINGEST_PVC_POLL_MAX:-900}"
  local poll_interval="${GOVINGEST_PVC_POLL_INTERVAL:-15}"
  local attached_found=0
  local disk="" zone="" users="" last_detach=""
  local disk_out="" disk_rc=0

  while :; do
    attached_found=0
    disk_out=""
    disk_rc=0
    disk_out="$(gcloud compute disks list --project="$PROJECT" --filter="name~'^pvc-'" \
      --format='value[separator="|"](name,zone.basename(),users,lastDetachTimestamp)' 2>&1)" || disk_rc=$?

    if [ "$disk_rc" -ne 0 ]; then
      echo "teardown: cannot list disks: ${disk_out}" >&2
      exit 1
    fi

    local regional_disks_found=0

    while IFS='|' read -r disk zone users last_detach; do
      [ -z "$disk" ] && continue
      [ -z "$zone" ] && continue
      case "$zone" in
        "${REGION}"-*)
          ;;
        *)
          continue
          ;;
      esac

      regional_disks_found=1
      local users_display="${users:-none}"
      local detach_display="${last_detach:-none}"
      echo "[$(date -u '+%Y-%m-%dT%H:%M:%SZ')] teardown: disk=${disk} zone=${zone} users=${users_display} lastDetachTimestamp=${detach_display}"

      if [ -z "$users" ]; then
        local del_out="" del_rc=0
        del_out="$(gcloud compute disks delete "$disk" --zone="$zone" --project="$PROJECT" --quiet 2>&1)" || del_rc=$?

        if [ "$del_rc" -eq 0 ]; then
          echo "teardown: deleted disk ${disk}"
        elif echo "$del_out" | grep -qiE '(not found|was not found)'; then
          echo "teardown: disk ${disk} already deleted"
        elif echo "$del_out" | grep -qiE 'already being used by'; then
          attached_found=1
        else
          echo "teardown: cannot delete disk ${disk}: ${del_out}" >&2
          exit 1
        fi
      else
        attached_found=1
      fi
    done <<< "$disk_out"

    if [ "$wait_mode" = "once" ]; then
      return 0
    fi

    # Check if zero regional disks remain.
    if [ "$regional_disks_found" -eq 0 ]; then
      return 0
    fi

    if [ "$attached_found" -eq 0 ]; then
      return 0
    fi

    if [ "$elapsed" -ge "$poll_max" ]; then
      echo "teardown: pvc-* disks stay after the wait limit (${poll_max}s). The remaining disks are listed above." >&2
      exit 1
    fi

    sleep "$poll_interval"
    elapsed=$((elapsed + poll_interval))
    if [ "$poll_interval" -eq 0 ]; then
      elapsed=$((poll_max + 1))
    fi
  done
}

if [ "$tf_rc" -ne 0 ]; then
  echo "teardown: terraform destroy exited ${tf_rc}. Attempting one-pass cleanup of unattached disks."
  delete_regional_pvc_disks "once"
  echo "teardown: terraform destroy failed. Run terraform force-unlock if a stale lock is the cause. Exit 1." >&2
  exit 1
fi

delete_regional_pvc_disks "wait"

# Delete Cloud Build bucket if it exists.
cloudbuild_check_out=""
cloudbuild_check_rc=0
cloudbuild_check_out="$(gcloud storage buckets describe "gs://${CLOUDBUILD_BUCKET}" --project="$PROJECT" \
  --format='value(name)' 2>&1)" || cloudbuild_check_rc=$?

if [ "$cloudbuild_check_rc" -eq 0 ]; then
  gcloud storage buckets update "gs://${CLOUDBUILD_BUCKET}" --soft-delete-duration=0 --project="$PROJECT"

  # Poll until soft_delete_policy.retentionDurationSeconds is 0 or empty.
  soft_delete_elapsed=0
  soft_delete_max="${GOVINGEST_SOFT_DELETE_WAIT:-30}"
  soft_delete_interval=2
  while :; do
    soft_delete_out=""
    soft_delete_rc=0
    soft_delete_out="$(gcloud storage buckets describe "gs://${CLOUDBUILD_BUCKET}" --project="$PROJECT" \
      --format='value(soft_delete_policy.retentionDurationSeconds)' 2>&1)" || soft_delete_rc=$?

    if [ "$soft_delete_rc" -ne 0 ]; then
      if echo "$soft_delete_out" | grep -qiE '(not found|404)'; then
        break
      fi
      echo "teardown: cannot read soft_delete_policy on ${CLOUDBUILD_BUCKET}: ${soft_delete_out}" >&2
      exit 1
    fi

    soft_delete_seconds="$(echo "$soft_delete_out" | xargs)"
    if [ -z "$soft_delete_seconds" ] || [ "$soft_delete_seconds" = "0" ]; then
      break
    fi

    if [ "$soft_delete_elapsed" -ge "$soft_delete_max" ]; then
      echo "teardown: soft_delete_policy on ${CLOUDBUILD_BUCKET} did not clear within ${soft_delete_max}s." >&2
      exit 1
    fi

    sleep "$soft_delete_interval"
    soft_delete_elapsed=$((soft_delete_elapsed + soft_delete_interval))
    if [ "$soft_delete_interval" -eq 0 ]; then
      soft_delete_elapsed=$((soft_delete_max + 1))
    fi
  done

  gcloud storage rm --recursive "gs://${CLOUDBUILD_BUCKET}" --project="$PROJECT"
elif echo "$cloudbuild_check_out" | grep -qiE '(not found|404)'; then
  : # Bucket does not exist, nothing to do.
else
  echo "teardown: cannot check Cloud Build bucket: ${cloudbuild_check_out}" >&2
  exit 1
fi

"$HERE/orphan-check.sh" --project "$PROJECT" --region "$REGION"
