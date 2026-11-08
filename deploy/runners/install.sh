#!/usr/bin/env bash
# Install the self-hosted runner in one cluster. Run it one time from the operator network (admin_cidrs), and again
# when the runner image changes. Then the deploy jobs of that cloud run inside the cluster.
#   deploy/runners/install.sh gcp ghcr.io/mmccalla/governed_data_ingestion_patterns-runner@sha256:...
# Needs a GitHub App installed on this repository only, with "Administration: read and write" on the repository
# (runner registration): GITHUB_APP_ID, GITHUB_APP_INSTALLATION_ID and GITHUB_APP_PRIVATE_KEY_FILE.
set -euo pipefail
CLOUD="${1:?usage: install.sh gcp|aws|azure RUNNER_IMAGE}"
IMAGE="${2:?usage: install.sh gcp|aws|azure RUNNER_IMAGE}"
: "${GITHUB_APP_ID:?}" "${GITHUB_APP_INSTALLATION_ID:?}" "${GITHUB_APP_PRIVATE_KEY_FILE:?}"
HERE="$(cd "$(dirname "$0")" && pwd)"
ARC=0.15.1
REPO_URL=https://github.com/mmccalla/Governed_Data_Ingestion_Patterns

helm upgrade --install arc oci://ghcr.io/actions/actions-runner-controller-charts/gha-runner-scale-set-controller \
  --version "$ARC" -n arc-systems --create-namespace --wait
kubectl apply -f "$HERE/rbac.yaml"
kubectl -n arc-runners create secret generic arc-github-app --dry-run=client -o yaml \
  --from-literal=github_app_id="$GITHUB_APP_ID" \
  --from-literal=github_app_installation_id="$GITHUB_APP_INSTALLATION_ID" \
  --from-file=github_app_private_key="$GITHUB_APP_PRIVATE_KEY_FILE" | kubectl apply -f -
sed "s|RUNNER_IMAGE|${IMAGE}|" "$HERE/values.yaml" > /tmp/arc-values.yaml
helm upgrade --install "govingest-${CLOUD}" oci://ghcr.io/actions/actions-runner-controller-charts/gha-runner-scale-set \
  --version "$ARC" -n arc-runners -f /tmp/arc-values.yaml \
  --set githubConfigUrl="$REPO_URL" --set githubConfigSecret=arc-github-app --wait
echo "runner scale set govingest-${CLOUD} is ready: deploy jobs use runs-on: govingest-${CLOUD}"
