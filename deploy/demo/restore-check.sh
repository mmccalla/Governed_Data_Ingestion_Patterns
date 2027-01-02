#!/usr/bin/env bash
# Step 11 of deploy/e2e.sh: back up the platform database, restore it in a second cluster and compare the ledger.
# deploy/e2e.sh sets NS and OUT. The restored cluster reads the same bucket and is deleted at the end.
set -euo pipefail
: "${NS:?}" "${OUT:?}"
SOURCE=platform-pg COPY=platform-pg-restore
sql() { kubectl -n "$NS" exec "$1" -c postgres -- psql -tAX -v ON_ERROR_STOP=1 -d govingest -c "$2"; }
clean() { kubectl -n "$NS" delete "cluster.postgresql.cnpg.io/$COPY" --ignore-not-found --wait=true >/dev/null || true; }
trap clean EXIT
clean

# The operator reads the output of the backup tools as JSON. The Google library must not print into it.
# This check also finds the fault on kind, where the backup itself does not use that library.
noise="$(kubectl -n "$NS" exec "$SOURCE-1" -c postgres -- python3 -c 'import google.cloud.storage')"
[ -z "$noise" ] || { echo "FAIL: the image of $SOURCE prints into the backup output: $noise" >&2; exit 1; }

backup="restore-check-$(date -u +%H%M%S)"
kubectl -n "$NS" apply -f - <<EOF
apiVersion: postgresql.cnpg.io/v1
kind: Backup
metadata: {name: $backup}
spec: {method: barmanObjectStore, cluster: {name: $SOURCE}}
EOF
if ! kubectl -n "$NS" wait "backup.postgresql.cnpg.io/$backup" --for=jsonpath='{.status.phase}'=completed --timeout=300s; then
  kubectl -n "$NS" get "backup.postgresql.cnpg.io/$backup" -o yaml >&2; exit 1
fi

# Compare both directions at a quiescent point. Concurrent changes must fail the drill.
ledger() {
  sql "$1" "select pipeline_id,run_id,state,encode(sha256(convert_to(intent::text, 'UTF8')), 'hex') from govingest_release order by 1,2"
}
heads() {
  sql "$1" "select pipeline_id,sequence,record_hash from govingest_evidence_head order by 1"
}
recovery_state() {
  local name digest
  for name in position held_key erasure_key erasure_work cdc_head evidence_pending; do
    # Compare sorted hashes including multiplicity. Never print raw keys, positions or pending payloads.
    digest="$(sql "$1" "select encode(sha256(convert_to(to_jsonb(r)::text, 'UTF8')), 'hex') from govingest_$name r order by 1")" || return 1
    printf '%s=%s\n' "$name" "$digest"
  done
}
# These rows are newer than the backup, so only the log archive can give them.
primary="$(kubectl -n "$NS" get "cluster.postgresql.cnpg.io/$SOURCE" -o jsonpath='{.status.currentPrimary}')"
sql "$primary" "create table if not exists restore_check (name text primary key); insert into restore_check values ('$backup')" >/dev/null
releases="$(sql "$primary" "select run_id from govingest_release where state = 'committed' order by run_id")"
expected="$(ledger "$primary")"
anchors="$(heads "$primary")"
state="$(recovery_state "$primary")"
[ -n "$expected" ] && [ -n "$anchors" ] && [ -n "$releases" ] || exit 1
wal="$(sql "$primary" "select pg_walfile_name(pg_current_wal_lsn())")"
sql "$primary" "select pg_switch_wal()" >/dev/null
for i in $(seq 1 60); do
  [ "$(sql "$primary" "select coalesce(last_archived_wal, '') >= '$wal' from pg_stat_archiver")" = t ] && break
  if [ "$i" = 60 ]; then echo "FAIL: the database log $wal did not reach the archive" >&2; exit 1; fi
  sleep 5
done

kubectl -n "$NS" get "cluster.postgresql.cnpg.io/$SOURCE" -o json | python3 -c '
import json, sys
source = json.load(sys.stdin)["spec"]
spec = {k: source[k] for k in ("imageName", "storage", "serviceAccountTemplate", "env") if k in source}
store = {**source["backup"]["barmanObjectStore"], "serverName": sys.argv[1]}
spec.update(instances=1, bootstrap={"recovery": {"source": "origin"}},
            externalClusters=[{"name": "origin", "barmanObjectStore": store}])
print(json.dumps({"apiVersion": "postgresql.cnpg.io/v1", "kind": "Cluster",
                  "metadata": {"name": sys.argv[2]}, "spec": spec}))' "$SOURCE" "$COPY" | kubectl -n "$NS" apply -f -
if ! kubectl -n "$NS" wait "cluster.postgresql.cnpg.io/$COPY" --for=condition=Ready --timeout=600s; then
  kubectl -n "$NS" get pods -l "cnpg.io/cluster=$COPY" >&2
  kubectl -n "$NS" logs -l "cnpg.io/cluster=$COPY" --all-containers --tail=40 >&2 || true
  exit 1
fi

[ "$(sql "$COPY-1" "select count(*) from restore_check where name = '$backup'")" = 1 ] \
  || { echo "FAIL: the restored database has no row from after the backup" >&2; exit 1; }
restored="$(ledger "$COPY-1")"
actual="$(heads "$COPY-1")"
recovered="$(recovery_state "$COPY-1")"
if [ "$state" != "$recovered" ] || [ "$restored" != "$expected" ] || [ "$actual" != "$anchors" ]; then
  echo "FAIL: restored releases, recovery state or evidence heads differ" >&2
  exit 1
fi
count="$(printf '%s\n' "$releases" | wc -l)"
head_count="$(printf '%s\n' "$anchors" | wc -l)"
sql "$primary" "drop table restore_check" >/dev/null
echo "restore check passed: $count committed releases and $head_count evidence positions are in the restored database" \
  | tee "$OUT/restore-check.txt"
