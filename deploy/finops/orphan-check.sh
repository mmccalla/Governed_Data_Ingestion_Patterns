#!/usr/bin/env bash
# Read-only check for billable test resources that stay after a live test.
#   deploy/finops/orphan-check.sh --project <id> --region <region>
# Exit 0 only if no billable test resource stays. Soft-deleted buckets are information only.
# gcloud storage buckets list cannot list soft-deleted buckets.
set -euo pipefail

PROJECT=""
REGION=""

usage() {
  echo "usage: deploy/finops/orphan-check.sh --project <id> --region <region>" >&2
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
    *)
      echo "unknown flag: $1" >&2
      usage
      exit 2
      ;;
  esac
done

if [ -z "$PROJECT" ] || [ -z "$REGION" ]; then
  usage
  exit 2
fi

remaining=0

report() {
  remaining=1
  printf '%s\n' "$*"
}

list_or_fail() {
  local out
  if ! out="$("$@")"; then
    echo "orphan-check: read failed: $*" >&2
    exit 1
  fi
  printf '%s' "$out"
}

print_lines() {
  local kind="$1"
  local text="$2"
  local line
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    report "$kind $line"
  done <<< "$text"
}

echo "orphan-check project=${PROJECT} region=${REGION}"

disks="$(list_or_fail gcloud compute disks list --project="$PROJECT" --format='value(name,zone)')"
print_lines "disk" "$disks"

snapshots="$(list_or_fail gcloud compute snapshots list --project="$PROJECT" --format='value(name)')"
print_lines "snapshot" "$snapshots"

# No --location: a zonal cluster or a cluster in a different region also bills.
# A cluster with zero nodes still stays, and the regional control plane still bills.
# currentNodeCount can be blank when the cluster has zero nodes. The cluster name still appears.
clusters="$(list_or_fail gcloud container clusters list --project="$PROJECT" --format='value(name,location,currentNodeCount,status)')"
print_lines "cluster" "$clusters"

# A stopped VM has status TERMINATED. The console can show Stopped. Disks of a stopped VM still bill.
instances="$(list_or_fail gcloud compute instances list --project="$PROJECT" --format='value(name,zone,status)')"
print_lines "instance" "$instances"

addresses="$(list_or_fail gcloud compute addresses list --project="$PROJECT" --format='value(name,region)')"
print_lines "address" "$addresses"

forwarding="$(list_or_fail gcloud compute forwarding-rules list --project="$PROJECT" --format='value(name,region)')"
print_lines "forwarding-rule" "$forwarding"

routers="$(list_or_fail gcloud compute routers list --project="$PROJECT" --format='value(name,region)')"
print_lines "router" "$routers"

repos="$(list_or_fail gcloud artifacts repositories list --project="$PROJECT" --format='value(name)')"
print_lines "artifact-registry" "$repos"

secrets="$(list_or_fail gcloud secrets list --project="$PROJECT" --format='value(name)')"
print_lines "secret" "$secrets"

buckets="$(list_or_fail gcloud storage buckets list --project="$PROJECT" --format='value(name)')"
prefix="${PROJECT}-govingest-"
cloudbuild="${PROJECT}_cloudbuild"
while IFS= read -r line; do
  [ -z "$line" ] && continue
  name="${line#gs://}"
  name="${name%/}"
  case "$name" in
    "${prefix}"*) report "bucket $name" ;;
    "$cloudbuild") report "bucket $name" ;;
  esac
done <<< "$buckets"

echo "information: gcloud storage buckets list does not list soft-deleted buckets. Soft-deleted buckets are not live buckets."

if [ "$remaining" -ne 0 ]; then
  echo "orphan-check: billable test resources stay" >&2
  exit 1
fi
echo "orphan-check: no billable test resource stays"
exit 0
