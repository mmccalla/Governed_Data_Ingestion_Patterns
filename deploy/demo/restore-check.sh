#!/usr/bin/env bash
# Step 11 of deploy/e2e.sh: back up the platform database, restore it in a second cluster and compare the ledger.
# deploy/e2e.sh sets NS and OUT. The restored cluster reads the same bucket and is deleted at the end.
set -euo pipefail
: "${NS:?}" "${OUT:?}"
SOURCE=platform-pg COPY=platform-pg-restore
watcher=
sql() { kubectl -n "$NS" exec "$1" -c postgres -- psql -tAXq -v ON_ERROR_STOP=1 -d govingest -c "$2"; }
clean() { kubectl -n "$NS" delete "cluster.postgresql.cnpg.io/$COPY" --ignore-not-found --wait=true >/dev/null || true; }
finish() {
  if [ -n "${watcher:-}" ]; then kill "$watcher" 2>/dev/null || true; fi
  clean
}
trap finish EXIT
clean

# The operator reads the output of the backup tools as JSON. The Google library must not print into it.
# This check also finds the fault on kind, where the backup itself does not use that library.
noise="$(kubectl -n "$NS" exec "$SOURCE-1" -c postgres -- python3 -c 'import google.cloud.storage')"
[ -z "$noise" ] || { echo "FAIL: the image of $SOURCE prints into the backup output: $noise" >&2; exit 1; }

backup="restore-check-$(date -u +%Y%m%d%H%M%S)-$(python3 -c 'import secrets; print(secrets.token_hex(6))')"
point="$backup-point"
kubectl -n "$NS" create -f - <<EOF
apiVersion: postgresql.cnpg.io/v1
kind: Backup
metadata: {name: $backup}
spec: {method: barmanObjectStore, cluster: {name: $SOURCE}}
EOF
if ! kubectl -n "$NS" wait "backup.postgresql.cnpg.io/$backup" --for=jsonpath='{.status.phase}'=completed --timeout=300s; then
  kubectl -n "$NS" get "backup.postgresql.cnpg.io/$backup" -o yaml >&2; exit 1
fi

# Bind the exact Barman backup and a unique named WAL point.
backup_id="$(kubectl -n "$NS" get "backup.postgresql.cnpg.io/$backup" -o jsonpath='{.status.backupId}')"
[[ "$backup_id" =~ ^[0-9]{8}T[0-9]{6}$ ]] || { echo "FAIL: missing or invalid backup ID" >&2; exit 1; }
script_dir="$(dirname "$0")"
inventory_query="$(cat "$script_dir/restore-inventory.sql")"
primary="$(kubectl -n "$NS" get "cluster.postgresql.cnpg.io/$SOURCE" -o jsonpath='{.status.currentPrimary}')"
# This marker is newer than the completed backup, so recovery must replay WAL.
sql "$primary" "create table if not exists restore_check (name text primary key); insert into restore_check values ('$backup')" >/dev/null
# Coordinate only this short capture with each cooperating PositionStore mutation
# transaction, not with the scheduler or the separate pipeline session lock.
capture_once() {
  timeout 20s kubectl -n "$NS" exec -i "$primary" -c postgres -- \
    psql -tAXq -v ON_ERROR_STOP=1 -v "point=$point" -v "inventory_query=$inventory_query" -d govingest \
    < "$script_dir/restore-capture.sql"
}
if [ "${1:-}" = kind ]; then
  . "$script_dir/restore-kind.sh"
  check_contention
fi
for i in 1 2 3 4 5; do
  capture="$(capture_once)"
  [ "$capture" = busy ] || break
  if [ "$i" = 5 ]; then echo "FAIL: restore capture busy" >&2; exit 1; fi
  sleep 1
done
expected="$(printf '%s' "$capture" | python3 -c 'import json,sys; print(json.dumps(json.load(sys.stdin)["inventory"],sort_keys=True,separators=(",",":")))' )"
target_wal="$(printf '%s' "$capture" | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_wal"])')"
[[ "$target_wal" =~ ^[0-9A-F]{24}$ ]] || { echo "FAIL: invalid target WAL" >&2; exit 1; }
# Deliberately add a later marker and archive its WAL. Recovery to latest instead
# of the named point must not pass. The capture lock has already been released.
sql "$primary" "insert into restore_check values ('$point-after')" >/dev/null
if [ "${1:-}" = kind ]; then later_order; fi
wal="$(sql "$primary" "select pg_walfile_name(pg_create_restore_point('$point-after'))")"
[[ "$wal" =~ ^[0-9A-F]{24}$ ]] || { echo "FAIL: invalid archive WAL" >&2; exit 1; }
sql "$primary" "select pg_switch_wal()" >/dev/null
# pg_stat_archiver is a progress signal, not proof of contiguous WAL availability.
# Actual named recovery and the markers are the acceptance tests.
for i in $(seq 1 60); do
  [ "$(sql "$primary" "select coalesce(last_archived_wal, '') >= '$wal' from pg_stat_archiver")" = t ] && break
  if [ "$i" = 60 ]; then echo "FAIL: the database log $wal did not reach the archive" >&2; exit 1; fi
  sleep 5
done

echo "backupID=$backup_id targetName=$point targetWAL=$target_wal laterWAL=$wal"
if [ "${1:-}" = kind ]; then
  [ "$(sql "$primary" "select (pg_stat_file('pg_wal/archive_status/$wal.done',true)).size is not null")" = t ] || {
    echo "FAIL: missing archive confirmation for $wal" >&2; exit 1;
  }
  echo "Archive confirmed $wal.done"
fi
manifest="$(kubectl -n "$NS" get "cluster.postgresql.cnpg.io/$SOURCE" -o json | python3 -c '
import json, sys
source = json.load(sys.stdin)["spec"]
spec = {k: source[k] for k in ("imageName", "storage", "serviceAccountTemplate", "env") if k in source}
store = {**source["backup"]["barmanObjectStore"], "serverName": sys.argv[1]}
spec.update(instances=1, bootstrap={"recovery": {"source": "origin", "recoveryTarget": {"backupID": sys.argv[3], "targetName": sys.argv[4]}}},
            externalClusters=[{"name": "origin", "barmanObjectStore": store}])
print(json.dumps({"apiVersion": "postgresql.cnpg.io/v1", "kind": "Cluster",
                  "metadata": {"name": sys.argv[2]}, "spec": spec}))' "$SOURCE" "$COPY" "$backup_id" "$point")"
if [ "${1:-}" = kind ]; then
  check_admission "$manifest"
  watch_stop &
  watcher=$!
fi
kubectl -n "$NS" apply -f - <<<"$manifest"
if ! kubectl -n "$NS" wait "cluster.postgresql.cnpg.io/$COPY" --for=condition=Ready --timeout=600s; then
  kubectl -n "$NS" get pods -l "cnpg.io/cluster=$COPY" >&2
  kubectl -n "$NS" logs -l "cnpg.io/cluster=$COPY" --all-containers --tail=40 >&2 || true
  exit 1
fi

[ "$(sql "$COPY-1" "select count(*) from restore_check where name = '$backup'")" = 1 ] \
  || { echo "FAIL: the restored database has no row from after the backup" >&2; exit 1; }
[ "$(sql "$COPY-1" "select count(*) from restore_check where name = '$point-after'")" = 0 ] \
  || { echo "FAIL: the restored database contains data after the restore point" >&2; exit 1; }
actual="$(sql "$COPY-1" "set timezone = 'UTC'; $inventory_query" | python3 -c 'import json,sys; print(json.dumps(json.load(sys.stdin),sort_keys=True,separators=(",",":")))')"
if [ "$actual" != "$expected" ]; then
  echo "FAIL: restored releases, recovery state or evidence heads differ" >&2
  exit 1
fi
if [ "${1:-}" = kind ]; then
  for i in $(seq 1 20); do
    [ -s "$OUT/restore-stop.txt" ] && break
    sleep 1
  done
  [ -s "$OUT/restore-stop.txt" ] || { echo "FAIL: no named recovery stop log" >&2; exit 1; }
  wait "$watcher"
  watcher=
  cat "$OUT/restore-stop.txt"
  [ "$(sql "$COPY-1" "select count(*) from govingest_release where run_id='$later_run'")" = 0 ]
  echo "All eight tables matched. Later P4 release $later_run and post-point marker absent."
fi
read -r count head_count <<< "$(printf '%s' "$expected" | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d["committed_count"],d["head_count"])')"
(( count > 0 && head_count > 0 )) || { echo "FAIL: empty committed or evidence inventory" >&2; exit 1; }
sql "$primary" "delete from restore_check where name in ('$backup','$point-after')" >/dev/null
echo "restore check passed: $count committed releases and $head_count evidence positions are in the restored database at $point" \
  | tee "$OUT/restore-check.txt"
