#!/usr/bin/env bash
# Start Docker for gate G8 (compose) and image builds. Safe to rerun.
set -euo pipefail

export PATH="/home/ubuntu/.local/bin:/usr/local/bin:$PATH"

if ! command -v docker >/dev/null 2>&1; then
  echo "docker not installed; skipping start"
  exit 0
fi

docker_ready() {
  docker info >/dev/null 2>&1 || sudo docker info >/dev/null 2>&1
}

if docker_ready; then
  sudo chmod 666 /var/run/docker.sock 2>/dev/null || true
  echo "docker already running"
  exit 0
fi

sudo mkdir -p /etc/docker
if [ ! -f /etc/docker/daemon.json ]; then
  sudo tee /etc/docker/daemon.json >/dev/null <<'EOF'
{
  "storage-driver": "fuse-overlayfs"
}
EOF
fi

sudo update-alternatives --set iptables /usr/sbin/iptables-legacy 2>/dev/null || true
sudo modprobe ip_tables 2>/dev/null || true

if ! pgrep -x dockerd >/dev/null 2>&1; then
  sudo nohup dockerd >/tmp/dockerd.log 2>&1 &
fi

for _ in $(seq 1 45); do
  if docker_ready; then
    sudo chmod 666 /var/run/docker.sock 2>/dev/null || true
    echo "docker ready"
    exit 0
  fi
  sleep 2
done

echo "docker failed to become ready" >&2
exit 1
