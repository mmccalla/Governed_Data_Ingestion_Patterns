#!/usr/bin/env bash
# One live test on Google Cloud, from an empty project to an empty project. The limit is 90 minutes (docs/finops.md).
#   export PROJECT=<id> ; REGION is europe-west2, the only approved region of Google Cloud (T7)
#   deploy/gcp-live-test.sh up      # images, infrastructure, kubectl access
#   deploy/gcp-live-test.sh resume  # only if "up" stopped after it started terraform apply
#   deploy/gcp-live-test.sh check   # the platform, the five pipelines and all checks (deploy/e2e.sh gcp)
#   deploy/gcp-live-test.sh down    # copies the evidence, then deletes all resources: start it by minute 75
# Needs gcloud, terraform, docker with Buildx, kubectl with gke-gcloud-auth-plugin, helm and envsubst.
# No step starts "down" by itself. A test that fails also needs "down".
set -euo pipefail
: "${PROJECT:?set PROJECT to the Google Cloud project ID}"
REGION="${REGION:-europe-west2}"
cd "$(dirname "$0")/.."
TF=deploy/terraform/gcp OUT=dist/live-test STATE="${PROJECT}-tfstate"
REGISTRY="${REGION}-docker.pkg.dev/${PROJECT}/govingest"
mkdir -p "$OUT"

# Cloud Shell refuses some of the parallel connections of docker push. Layers that arrived stay, so try again.
push() {
  for _ in $(seq 1 30); do docker push -q "$1" && return 0; sleep 2; done
  echo "gcp-live-test.sh: cannot push $1" >&2; return 1
}

up() {
  deploy/finops/orphan-check.sh --project "$PROJECT" --region "$REGION"      # stops if the project is not clean
  docker build -t "$REGISTRY/runtime:test" --target runtime .
  docker build -t "$REGISTRY/test:test" --target test --build-arg LOCK=requirements-dev.lock .
  if ! gcloud storage buckets describe "gs://$STATE" --project="$PROJECT" >/dev/null 2>&1; then
    gcloud storage buckets create "gs://$STATE" --project="$PROJECT" --location="$REGION" \
      --uniform-bucket-level-access --public-access-prevention
    gcloud storage buckets update "gs://$STATE" --versioning
  fi
  # The log bucket is permanent, like the state bucket: Google keeps a deleted log bucket for 7 days (D31).
  if ! gcloud logging buckets describe govingest --location="$REGION" --project="$PROJECT" >/dev/null 2>&1; then
    gcloud logging buckets create govingest --location="$REGION" --project="$PROJECT" --retention-days=30 \
      --description="Logs of the govingest platform in the approved region"
  fi
  # The two positional arguments stay together: gcloud refuses an option between them.
  gcloud logging sinks update _Default \
    "logging.googleapis.com/projects/$PROJECT/locations/$REGION/buckets/govingest" --project="$PROJECT" --quiet
  cat > "$TF/terraform.tfvars" <<EOF
project                              = "$PROJECT"
region                               = "$REGION"
admin_cidrs                          = []
environment                          = "live-test"
test_run                             = "r$(date -u +%Y%m%d%H%M)"
live_test                            = true
temporary_bucket_soft_delete_seconds = 0
EOF
  terraform -chdir="$TF" init -input=false -lockfile=readonly -backend-config="bucket=$STATE"
  { echo "commit $(git rev-parse HEAD)"; echo "start $(date -u +%FT%TZ)"; echo "teardown by $(date -u -d '+75 min' +%FT%TZ)"
    echo "clean by $(date -u -d '+90 min' +%FT%TZ)"; } | tee "$OUT/times.txt"
  resume
}

# Cloud Shell also refuses some connections of Terraform. Apply makes only what is absent, so a new try is safe.
resume() {
  for try in 1 2 3; do
    terraform -chdir="$TF" apply -input=false -auto-approve && break
    [ "$try" -lt 3 ] || { echo "gcp-live-test.sh: terraform apply failed 3 times" >&2; return 1; }
    sleep 10
  done
  gcloud auth configure-docker "${REGION}-docker.pkg.dev" --quiet
  push "$REGISTRY/runtime:test"
  push "$REGISTRY/test:test"
  terraform -chdir="$TF" output -raw env_file > deploy/env/gcp.env
  cat >> deploy/env/gcp.env <<'EOF'
SUPPLIER_SFTP_URL=sftp://govingest@sftp-suppliers.govingest:2222/
CRM_BASE_URL=http://crm-api.govingest:8080
PARTNER_CATALOG_URI=http://lakekeeper.govingest:8181/catalog
PARTNER_WAREHOUSE=partner
EOF
  gcloud container clusters get-credentials govingest --location="$REGION" --project="$PROJECT" --dns-endpoint
  kubectl get nodes
}

digest() { docker inspect --format '{{index .RepoDigests 0}}' "$REGISTRY/$1:test"; }

check() {
  IMAGE="$(digest runtime)" TEST_IMAGE="$(digest test)" E2E_OUT="$PWD/$OUT/e2e" deploy/e2e.sh gcp
  NS=govingest IMAGE="$(digest runtime)" OUT="$PWD/$OUT/e2e" deploy/demo/location-checks.sh
}

down() {
  local bucket="gs://${PROJECT}-govingest-evidence"
  mkdir -p "$OUT/evidence-bucket"
  # An empty or absent bucket has nothing to copy. A copy that fails stops the teardown.
  if gcloud storage ls "$bucket/**" >/dev/null 2>&1; then
    gcloud storage cp --recursive "$bucket/*" "$OUT/evidence-bucket/"
  fi
  deploy/finops/teardown.sh --project "$PROJECT" --region "$REGION" --tf-dir "$TF" --yes --evidence-copied \
    --evidence-dir "$OUT"
  echo "clean $(date -u +%FT%TZ)" | tee -a "$OUT/times.txt"
}

case "${1:-}" in
  up|resume|check|down) "$1" ;;
  *) echo "usage: PROJECT=<id> deploy/gcp-live-test.sh up|resume|check|down" >&2; exit 2 ;;
esac
