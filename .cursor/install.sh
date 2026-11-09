#!/usr/bin/env bash
# Idempotent Cloud Agent bootstrap for govingest (both workspace repos).
set -euo pipefail

OPA_VERSION=1.22.2
GITLEAKS_VERSION=8.28.0
TRIVY_VERSION=0.76.2
KUSTOMIZE_VERSION=5.8.3
KUSTOMIZE_SHA256=cb9e31198d3f63b44848bd0afc4c8efc56e6cfef9c93a4a39a211940e6decd61
TERRAFORM_VERSION=1.13.4
HELM_VERSION=3.16.4

export DEBIAN_FRONTEND=noninteractive

if ! command -v python3.13 >/dev/null 2>&1; then
  sudo apt-get update -qq
  sudo apt-get install -y --no-install-recommends software-properties-common ca-certificates curl git \
    build-essential xz-utils
  sudo add-apt-repository -y ppa:deadsnakes/ppa
  sudo apt-get update -qq
  sudo apt-get install -y --no-install-recommends python3.13 python3.13-venv python3.13-dev
fi

if ! command -v docker >/dev/null 2>&1 || ! docker compose version >/dev/null 2>&1; then
  sudo apt-get update -qq
  sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -o Dpkg::Options::="--force-confold" \
    --no-install-recommends docker.io docker-compose-v2 fuse-overlayfs iptables unzip
  sudo usermod -aG docker ubuntu || true
fi

install_bin() {
  local name="$1" url="$2" sha="${3:-}" inner="${4:-$1}"
  if command -v "$name" >/dev/null 2>&1; then
    return 0
  fi
  local tmp ext=".bin"
  case "$url" in
    *.tar.gz) ext=".tar.gz" ;;
    *.tgz) ext=".tgz" ;;
  esac
  tmp="$(mktemp --suffix="$ext")"
  local attempt
  for attempt in 1 2 3 4; do
  if curl -sSfL -o "$tmp" "$url"; then
  break
  fi
  [ "$attempt" -eq 4 ] && exit 22
  sleep $((attempt * 4))
  done
  if [ -n "$sha" ]; then
    echo "$sha  $tmp" | sha256sum -c -
  fi
  case "$ext" in
    .tar.gz|.tgz)
      tar -xzf "$tmp" -C /tmp
      sudo install -m 0755 "/tmp/$inner" "/usr/local/bin/$name"
      ;;
    *)
      sudo install -m 0755 "$tmp" "/usr/local/bin/$name"
      ;;
  esac
  rm -f "$tmp"
}

install_bin opa "https://github.com/open-policy-agent/opa/releases/download/v${OPA_VERSION}/opa_linux_amd64_static" "" opa_linux_amd64_static
install_bin gitleaks "https://github.com/gitleaks/gitleaks/releases/download/v${GITLEAKS_VERSION}/gitleaks_${GITLEAKS_VERSION}_linux_x64.tar.gz" "" gitleaks
install_bin trivy "https://github.com/aquasecurity/trivy/releases/download/v${TRIVY_VERSION}/trivy_${TRIVY_VERSION}_Linux-64bit.tar.gz" \
  bc0fc726e017b8927a62b2d3531d7a84ee01769daf5c99ed866dced54089fdbf trivy
install_bin kustomize "https://github.com/kubernetes-sigs/kustomize/releases/download/kustomize%2Fv${KUSTOMIZE_VERSION}/kustomize_v${KUSTOMIZE_VERSION}_linux_amd64.tar.gz" \
  "$KUSTOMIZE_SHA256" kustomize

if ! command -v terraform >/dev/null 2>&1; then
  tmp="$(mktemp -d)"
  curl -sSfL -o "$tmp/terraform.zip" "https://releases.hashicorp.com/terraform/${TERRAFORM_VERSION}/terraform_${TERRAFORM_VERSION}_linux_amd64.zip"
  unzip -q "$tmp/terraform.zip" -d "$tmp"
  sudo mv "$tmp/terraform" /usr/local/bin/terraform
  rm -rf "$tmp"
fi

if ! command -v helm >/dev/null 2>&1; then
  tmp="$(mktemp -d)"
  curl -sSfL -o "$tmp/helm.tgz" "https://get.helm.sh/helm-v${HELM_VERSION}-linux-amd64.tar.gz"
  tar -xzf "$tmp/helm.tgz" -C "$tmp"
  sudo mv "$tmp/linux-amd64/helm" /usr/local/bin/helm
  rm -rf "$tmp"
fi

PY=python3.13
"$PY" -m pip install --user -q pip setuptools wheel
export PATH="$HOME/.local/bin:$PATH"

for repo in Governed_Data_Ingestion_Patterns Governed_Data_Ingestion_Patterns_Pulsar; do
  root="/agent/repos/$repo"
  [ -d "$root" ] || continue
  cd "$root"
  "$PY" -m pip install -q --require-hashes --no-deps -r requirements-dev.lock
  "$PY" -m pip install -q --no-deps -e .
done

echo "govingest install complete: $($PY -m govingest.cli --help 2>/dev/null | head -1 || govingest validate 2>&1 | head -1 || true)"
