#!/usr/bin/env bash
# Wait until CloudNativePG reconciles role govingest_replication on Cluster oms-db.
# Success: status.managedRolesStatus.byStatus.reconciled contains govingest_replication,
# and status.managedRolesStatus.cannotReconcile is empty.
# This script does not read Secret oms-db-app and does not print secret values.
# After this check, restart deploy/connect so DirectoryConfigProvider reads the current Secret volume:
#   kubectl -n govingest rollout restart deploy/connect
#   kubectl -n govingest rollout status deploy/connect --timeout=300s
set -euo pipefail
NS="${NS:-govingest}"
TIMEOUT_SECONDS="${OMS_ROLE_WAIT_SECONDS:-600}"
deadline=$((SECONDS + TIMEOUT_SECONDS))

reconciled=""
cannot=""
cannot_by_status=""
while [ "$SECONDS" -lt "$deadline" ]; do
  reconciled="$(kubectl -n "$NS" get cluster.postgresql.cnpg.io/oms-db \
    -o jsonpath='{.status.managedRolesStatus.byStatus.reconciled}' 2>/dev/null || true)"
  cannot="$(kubectl -n "$NS" get cluster.postgresql.cnpg.io/oms-db \
    -o jsonpath='{.status.managedRolesStatus.cannotReconcile}' 2>/dev/null || true)"
  cannot_by_status="$(kubectl -n "$NS" get cluster.postgresql.cnpg.io/oms-db \
    -o jsonpath='{.status.managedRolesStatus.byStatus.cannotReconcile}' 2>/dev/null || true)"
  if printf '%s' "$reconciled" | grep -q 'govingest_replication'; then
    if { [ -z "$cannot" ] || [ "$cannot" = "{}" ] || [ "$cannot" = "[]" ]; } && \
       { [ -z "$cannot_by_status" ] || [ "$cannot_by_status" = "{}" ] || [ "$cannot_by_status" = "[]" ]; }; then
      echo "oms-db role govingest_replication is reconciled"
      exit 0
    fi
  fi
  sleep 2
done

echo "oms-db role govingest_replication did not reconcile in ${TIMEOUT_SECONDS}s" >&2
echo "reconciled=${reconciled}" >&2
echo "cannotReconcile=${cannot}${cannot_by_status}" >&2
exit 1
