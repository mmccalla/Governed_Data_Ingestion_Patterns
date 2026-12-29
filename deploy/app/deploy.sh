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
# Cloud activation requires an independently issued witness, not only an env var.
# The receiver and registration init container validate signature, bindings and expiry.
if [ "$ENV" != local ]; then
  kubectl -n "$NS" get configmap govingest-residency-witness >/dev/null || {
    echo "Cloud deployment denied: independently verified residency witness is missing." >&2
    exit 1
  }
fi
# A Job cannot change after it starts. Delete the old registration Job, so that each deployment registers again.
kubectl -n "$NS" delete job -l app.kubernetes.io/name=register-connectors --ignore-not-found --wait=true
# Render, then set the image on every container that uses the logical name "govingest".
kubectl kustomize "$overlay" \
  | sed "s|image: ghcr.io/mmccalla/governed_data_ingestion_patterns$|image: ${IMAGE}|" \
  | subst | kubectl apply --server-side -f -
kubectl -n "$NS" get configmap govingest-dags >/dev/null

# Airflow starts each task pod with this image (Airflow variable govingest_image).
# Pass the values file so the Airflow image and the pause setting stay current on upgrade.
helm upgrade airflow apache-airflow/airflow -n "$NS" --reuse-values --version 1.22.0 \
  -f "$HERE/../helm/airflow-values.yaml" \
  --set-json "env=[{\"name\":\"AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION\",\"value\":\"True\"},{\"name\":\"AIRFLOW__CORE__LOAD_EXAMPLES\",\"value\":\"False\"},{\"name\":\"AIRFLOW_VAR_GOVINGEST_IMAGE\",\"value\":\"${IMAGE}\"}]"
# Wait for the Airflow workloads, not with helm --wait: the chart migration Job is deleted after it completes
# (ttlSecondsAfterFinished), and helm --wait then fails on the missing Job.
kubectl -n "$NS" rollout status deploy -l release=airflow --timeout=600s
kubectl -n "$NS" rollout status statefulset -l release=airflow --timeout=600s
kubectl -n "$NS" rollout status deploy/airflow-dag-processor --timeout=600s
kubectl -n "$NS" rollout status deploy/opa --timeout=300s
kubectl -n "$NS" rollout status deploy -l app.kubernetes.io/name=receiver --timeout=300s
# The source databases must accept connections before this step.
if ! kubectl -n "$NS" wait job -l app.kubernetes.io/name=register-connectors --for=condition=Complete --timeout=900s; then
  echo "deploy.sh: the connector registration did not complete. The answers of Kafka Connect follow." >&2
  kubectl -n "$NS" logs -l app.kubernetes.io/name=register-connectors -c register --tail=20 >&2 || true
  exit 1
fi
# DAGs stay paused until the sources are ready. This script does not unpause a DAG. Unpause the DAGs after the sources are ready.
echo "deployed ${IMAGE} to ${ENV}"
