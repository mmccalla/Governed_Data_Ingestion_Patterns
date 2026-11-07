"""Kit P4 acceptance tests (Section 9.11) with the store orders example (Section 10.5)."""
import json

from conftest import REPO, spec, table_rows

from govingest import runner
from govingest.assemble import debezium_config
from govingest.buffer import Topic
from govingest.spec import Pipeline
from sim.debezium import OrdersDb, order

SPEC = spec("oms/store-orders/orders.pipeline.yaml")
TABLE = "trusted.oms.orders"


def test_snapshot_then_changes_with_soft_delete_and_postcode_district(ws):
    db = OrdersDb(Topic(ws, "ingest-oms-orders"))
    db.snapshot([order(i) for i in range(1, 501)])
    rec = runner.run(SPEC, ws)
    assert rec["status"] == "published", rec.get("error")
    db.update(7, status="picked")
    db.update(7, status="dispatched")
    db.delete(9)
    db.insert(order(501, postcode="M1 1AE"))
    rec = runner.run(SPEC, ws)
    assert rec["status"] == "published"
    rows = {r["order_id"]: r for r in table_rows(ws, TABLE)}
    assert len(rows) == 501
    assert rows[7]["status"] == "dispatched"
    assert rows[9]["deleted_at"] is not None
    assert rows[501]["delivery_postcode"] == "M1" and rows[1]["delivery_postcode"] == "SW1A"


def test_restart_replays_events_without_duplicates(ws):
    db = OrdersDb(Topic(ws, "ingest-oms-orders"))
    db.snapshot([order(i) for i in range(1, 51)])
    runner.run(SPEC, ws)
    from govingest.position import PositionStore
    store = PositionStore(ws)
    _, v = store.get("store-orders-p4")
    store.compare_and_set("store-orders-p4", v, 0)        # simulate a connector restart from an old offset
    db.update(3, status="cancelled")
    rec = runner.run(SPEC, ws)
    assert rec["status"] == "published"
    rows = table_rows(ws, TABLE)
    assert len(rows) == 50 and next(r for r in rows if r["order_id"] == 3)["status"] == "cancelled"


def test_extra_column_from_source_stops_the_stream(ws):
    db = OrdersDb(Topic(ws, "ingest-oms-orders"))
    db.insert({**order(1), "customer_phone": "07700 900000"})
    rec = runner.run(SPEC, ws)
    assert rec["status"] == "failed" and "schema_drift" in rec["error"]


def test_generated_connector_captures_only_contract_columns():
    p = Pipeline.load(SPEC)
    cols = debezium_config(p)["config"]["column.include.list"].split(",")
    assert {c.rsplit(".", 1)[1] for c in cols} == {f.name for f in p.contract.fields} - {"deleted_at"}
