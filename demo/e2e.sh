#!/usr/bin/env bash
# End-to-end demo: gates, assemble, deploy to Airflow, sources send data, Airflow runs, data products in the catalogue.
# Local stand-ins: a folder for the Composer bucket, a JSONL log for the Kafka topic, SQLite for the catalogue.
set -euo pipefail
REPO=$(cd "$(dirname "$0")/.." && pwd); cd "$REPO"
: "${DEMO:?set DEMO to an empty folder}"; : "${AIRFLOW_BIN:?set AIRFLOW_BIN to the folder holding the airflow command}"
export GOVINGEST_HOME=$DEMO/ws GOVINGEST_SOURCES=$DEMO/sources PYTHONPATH=$REPO
export AIRFLOW_HOME=$DEMO/airflow AIRFLOW__CORE__LOAD_EXAMPLES=False AIRFLOW__CORE__DAGS_FOLDER=$DEMO/airflow/dags
export CRM_BASE_URL=http://127.0.0.1:18080
step() { printf '\n######## %s\n' "$*"; }

step "1 Gates (the same targets as the pull request check)"
make -s ci BASE=main

step "2 Assemble and deploy (deploy.yml does gcloud storage rsync to the Composer bucket)"
govingest assemble --out build
govingest deploy --build build --target "$AIRFLOW_HOME"
"$AIRFLOW_BIN"/airflow db migrate >/dev/null 2>&1
"$AIRFLOW_BIN"/airflow variables set environment local >/dev/null

step "3 Secrets (Secret Manager in GCP) and source systems"
python3 - <<'PY'
from govingest import secrets; from govingest.workspace import Workspace
w = Workspace.from_env()
for ref, val in {"prod/crm/api-client": "local-dev-secret", "prod/platform/tokenisation-key": "demo-key",
                 "prod/payments/webhook-current": "whsec-current", "prod/payments/webhook-next": "whsec-next"}.items():
    secrets.put(ref, val, w)
PY
python3 demo/crm_server.py 18080 > "$DEMO/crm.log" 2>&1 & CRM=$!
govingest receive products/payments/payment-status/payment_events.pipeline.yaml --port 18443 > "$DEMO/receiver.log" 2>&1 & RCV=$!
trap 'kill $CRM $RCV 2>/dev/null || true' EXIT
python3 -c "import time,socket;[time.sleep(0.2) for _ in range(50) if socket.socket().connect_ex(('127.0.0.1',18443))]"
python3 demo/seed_sources.py http://127.0.0.1:18443/hooks/payments

step "4 Airflow runs each assembled DAG"
for d in supplier-prices-p1 crm-accounts-p2 payment-events-p3 store-orders-p4 partner-sales-p5; do
  "$AIRFLOW_BIN"/airflow dags test "$d" > "$DEMO/dag-$d.log" 2>&1
  printf '%-20s %s\n' "$d" "$(grep -o 'state=[a-z]*, run_type' "$DEMO/dag-$d.log" | tail -1 | cut -d, -f1)"
done

step "5 Evidence and data products"
govingest verify-evidence
python3 demo/report.py
