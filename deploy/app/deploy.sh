#!/usr/bin/env bash
# Deploy the assembled govingest application with one image digest. The same script runs on a laptop and in CI.
#   deploy/app/deploy.sh local ghcr.io/mmccalla/governed_data_ingestion_patterns@sha256:...
#   deploy/app/deploy.sh gcp   ghcr.io/mmccalla/governed_data_ingestion_patterns@sha256:...
set -euo pipefail
ENV="${1:?usage: deploy.sh local|gcp|aws|azure IMAGE}"
IMAGE="${2:?usage: deploy.sh local|gcp|aws|azure IMAGE}"
HERE="$(cd "$(dirname "$0")" && pwd)"
NS=govingest
VARS=""
if [ "$ENV" != local ]; then
  set -a; . "$HERE/../env/$ENV.env"; set +a
  VARS="$(sed -n 's/^\([A-Z_][A-Z0-9_]*\)=.*/${\1}/p' "$HERE/../env/$ENV.env" | tr '\n' ' ')"
fi
subst() { if [ -n "$VARS" ]; then envsubst "$VARS"; else cat; fi; }
overlay="$HERE/overlays/$ENV"
# Render, then set the image on every container that uses the logical name "govingest".
kubectl kustomize --load-restrictor LoadRestrictionsNone "$overlay" \
  | sed "s|image: ghcr.io/mmccalla/governed_data_ingestion_patterns$|image: ${IMAGE}|" \
  | subst | kubectl apply --server-side -f -

# Airflow starts each task pod with this image (Airflow variable govingest_image).
helm upgrade airflow apache-airflow/airflow -n "$NS" --reuse-values --version 1.22.0 \
  --set-json "env=[{\"name\":\"AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION\",\"value\":\"False\"},{\"name\":\"AIRFLOW__CORE__LOAD_EXAMPLES\",\"value\":\"False\"},{\"name\":\"AIRFLOW_VAR_GOVINGEST_IMAGE\",\"value\":\"${IMAGE}\"}]"
# Wait for the Airflow workloads, not with helm --wait: the chart migration Job is deleted after it completes
# (ttlSecondsAfterFinished), and helm --wait then fails on the missing Job.
kubectl -n "$NS" rollout status deploy -l release=airflow --timeout=600s
kubectl -n "$NS" rollout status statefulset -l release=airflow --timeout=600s
kubectl -n "$NS" rollout status deploy/opa --timeout=300s
kubectl -n "$NS" rollout status deploy -l app.kubernetes.io/name=receiver --timeout=300s
echo "deployed ${IMAGE} to ${ENV}"
