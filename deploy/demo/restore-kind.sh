# Sourced only by the local kind drill. Never inject orders in a cloud run.
check_admission() {
  local invalid rejection
  kubectl -n "$NS" create --dry-run=server -f - <<<"$1" >/dev/null
  invalid="$(python3 -c 'import json,sys
m=json.load(sys.stdin)
del m["spec"]["bootstrap"]["recovery"]["recoveryTarget"]["backupID"]
print(json.dumps(m))' <<<"$1")"
  if rejection="$(kubectl -n "$NS" create --dry-run=server -f - <<<"$invalid" 2>&1)"; then
    echo 'FAIL: webhook accepted a target without backupID' >&2
    return 1
  fi
  [[ "$rejection" == *"BackupID is missing"* ]] || { echo "$rejection" >&2; return 1; }
  echo 'CNPG dry-run admitted named recovery and rejected omission: BackupID is missing'
}

check_contention() {
  local writer i
  sql "$primary" "begin; select pg_advisory_xact_lock_shared(7304911002); select pg_sleep(8); commit" >/dev/null &
  writer=$!
  for i in $(seq 1 20); do
    if [ "$(sql "$primary" "select exists(select from pg_stat_activity where wait_event='PgSleep' and query like 'begin; select pg_advisory_xact_lock_shared(7304911002)%')")" = t ]; then
      [ "$(capture_once)" = busy ] || return 1
      wait "$writer"
      echo 'Busy capture refused during a shared writer transaction'
      return
    fi
    sleep 0.2
  done
  echo 'FAIL: writer contention not observed' >&2
  return 1
}

later_order() {
  local i boundary
  boundary="$(sql "$primary" "select clock_timestamp()")"
  sql "$primary" "select pg_switch_wal()" >/dev/null
  kubectl -n "$NS" exec oms-db-1 -c postgres -- psql -Xq -v ON_ERROR_STOP=1 -d oms \
    -c "insert into public.orders (order_id, store_id, status, delivery_postcode, total_amount) values (501,104,'placed','SW1A 1AA',511)"
  for i in $(seq 1 60); do
    later_run="$(sql "$primary" "select run_id from govingest_release where pipeline_id='store-orders-p4' and state='committed' and intent->'record'->>'rows_upserted'='1' and committed_at > '$boundary'")"
    if [[ "$later_run" =~ ^[a-zA-Z0-9_-]+$ ]]; then
      echo "Scheduled P4 committed after WAL switch: order 501, run $later_run"
      return
    fi
    sleep 5
  done
  echo 'FAIL: no later scheduled P4 release' >&2
  return 1
}

# Recovery can run in a short-lived bootstrap pod. Keep only the matching stop message.
watch_stop() {
  local pod
  while :; do
    for pod in $(kubectl -n "$NS" get pods -l "cnpg.io/cluster=$COPY" -o name); do
      if kubectl -n "$NS" logs "$pod" --all-containers --tail=-1 2>/dev/null |
        grep -Eo "recovery stopping at restore point .{0,4}$point([^a-zA-Z0-9_-]|$)" > "$OUT/restore-stop.txt"; then
        return
      fi
    done
    sleep 1
  done
}
