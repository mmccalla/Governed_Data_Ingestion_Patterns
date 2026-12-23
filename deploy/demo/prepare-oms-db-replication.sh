#!/usr/bin/env bash
# CloudNativePG reserves Secret <cluster>-replication for the streaming_replica TLS certificate.
# Cluster oms-db therefore creates Secret oms-db-replication of type kubernetes.io/tls.
# Role govingest_replication needs a password Secret named oms-db-replication.
# This script moves the TLS Secret to oms-db-replication-tls, points the Cluster at that Secret,
# and then deletes the TLS Secret that used the reserved name.
# The script does not print Secret values.
set -euo pipefail
NS="${NS:-govingest}"
TIMEOUT_SECONDS="${OMS_TLS_WAIT_SECONDS:-600}"
deadline=$((SECONDS + TIMEOUT_SECONDS))

tls_type=""
while [ "$SECONDS" -lt "$deadline" ]; do
  tls_type="$(kubectl -n "$NS" get secret oms-db-replication -o jsonpath='{.type}' 2>/dev/null || true)"
  current="$(kubectl -n "$NS" get cluster.postgresql.cnpg.io/oms-db \
    -o jsonpath='{.spec.certificates.replicationTLSSecret}' 2>/dev/null || true)"
  client_ca="$(kubectl -n "$NS" get cluster.postgresql.cnpg.io/oms-db \
    -o jsonpath='{.spec.certificates.clientCASecret}' 2>/dev/null || true)"
  if [ "$current" = "oms-db-replication-tls" ] && [ "$client_ca" = "oms-db-ca" ] && \
     kubectl -n "$NS" get secret oms-db-replication-tls >/dev/null 2>&1; then
    echo "oms-db replication TLS Secret is oms-db-replication-tls"
    exit 0
  fi
  if [ "$tls_type" = "kubernetes.io/tls" ]; then
    break
  fi
  sleep 2
done

if [ "$tls_type" != "kubernetes.io/tls" ]; then
  echo "Secret oms-db-replication of type kubernetes.io/tls did not appear in ${TIMEOUT_SECONDS}s" >&2
  exit 1
fi

# Copy the operator TLS Secret to the new name. Strip server-side metadata. Do not print the Secret.
kubectl -n "$NS" get secret oms-db-replication -o json | python3 -c '
import json, sys
secret = json.load(sys.stdin)
secret["metadata"] = {
    "name": "oms-db-replication-tls",
    "namespace": secret["metadata"]["namespace"],
    "labels": secret["metadata"].get("labels") or {},
}
json.dump(secret, sys.stdout)
' | kubectl apply -f - >/dev/null

# The webhook requires clientCASecret when replicationTLSSecret is set.
kubectl -n "$NS" patch cluster.postgresql.cnpg.io/oms-db --type merge \
  -p '{"spec":{"certificates":{"clientCASecret":"oms-db-ca","replicationTLSSecret":"oms-db-replication-tls"}}}' >/dev/null

# Wait until the Cluster records the new TLS Secret name, then free the reserved name.
deadline=$((SECONDS + TIMEOUT_SECONDS))
while [ "$SECONDS" -lt "$deadline" ]; do
  current="$(kubectl -n "$NS" get cluster.postgresql.cnpg.io/oms-db \
    -o jsonpath='{.spec.certificates.replicationTLSSecret}' 2>/dev/null || true)"
  if [ "$current" = "oms-db-replication-tls" ]; then
    kubectl -n "$NS" delete secret oms-db-replication --ignore-not-found >/dev/null
    echo "moved oms-db replication TLS Secret to oms-db-replication-tls"
    exit 0
  fi
  sleep 2
done

echo "Cluster oms-db did not accept replicationTLSSecret oms-db-replication-tls" >&2
exit 1
