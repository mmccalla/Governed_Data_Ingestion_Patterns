"""Kit P4 acceptance tests (Section 9.11) with the store orders example (Section 10.7).

Real Debezium: a Kafka Connect worker with the Debezium PostgreSQL connector reads the write-ahead log of a
real Postgres source (wal_level=logical) and writes to Kafka. tests/compose.yaml starts these services.
The connector configuration is the assembled artefact, with test names for the table, slot and topic."""
import json
import os
import re
import uuid

import psycopg
import pytest
import requests
from conftest import spec, table_rows, wait_for

from govingest import runner
from govingest.assemble import debezium_config
from govingest.buffer import Topic
from govingest.spec import Pipeline

SPEC = spec("oms/store-orders/orders.pipeline.yaml")
TABLE = "trusted.oms.orders"
CONNECT = os.environ.get("GOVINGEST_TEST_CONNECT_URL")
OMS_DSN = os.environ.get("GOVINGEST_TEST_OMS_DSN")
OMS_HOST_FROM_CONNECT = os.environ.get("GOVINGEST_TEST_OMS_HOST_FROM_CONNECT", "oms-db")


def _order(i, status="placed", postcode="SW1A 1AA"):
    return (i, 100 + i % 7, status, postcode, f"{10 + i:.2f}")


@pytest.fixture()
def oms(plat, kafka):
    """A source table, a connector from the assembled configuration and the buffer topic."""
    from conftest import require_or_skip
    require_or_skip(bool(CONNECT and OMS_DSN),
        "needs Kafka Connect with Debezium and a source Postgres (tests/compose.yaml)")
    sfx = uuid.uuid4().hex[:8]
    table = f"orders_{sfx}"
    with psycopg.connect(OMS_DSN, autocommit=True) as c:
        c.execute(f"""create table public.{table} (order_id bigint primary key, store_id integer not null,
                      status text not null, delivery_postcode text, total_amount numeric(12,2) not null,
                      updated_at timestamptz not null default now())""")
        c.execute(f"alter table public.{table} replica identity full")      # kit setting replica_identity: full
        c.execute("""create table if not exists public.govingest_heartbeat (
                      id integer primary key, ts timestamptz not null default now())""")
    p = Pipeline.load(SPEC)
    cfg = debezium_config(p)
    topic = plat.topic(p.kit["topic"])
    name = f"store-orders-{sfx}"
    cfg["config"].update({
        "database.hostname": OMS_HOST_FROM_CONNECT, "database.port": "5432", "database.user": "postgres",
        "database.password": "postgres", "database.dbname": "oms", "topic.prefix": name,
        "table.include.list": f"public.{table},public.govingest_heartbeat",
        "column.include.list": ",".join(f"public.{table}.{c}" for c in p.kit["column_include_list"]),
        "slot.name": f"slot_{sfx}", "publication.name": f"pub_{sfx}", "transforms.route.replacement": topic,
        "transforms.route.regex": name.replace("-", "\\-") + r"\.(?:" + re.escape(f"public.{table}") + r")"})
    Topic(kafka, topic).ensure(partitions=1)
    r = requests.put(f"{CONNECT}/connectors/{name}/config", json=cfg["config"], timeout=30)
    assert r.status_code in (200, 201), r.text
    yield table, Topic(kafka, topic), name
    requests.delete(f"{CONNECT}/connectors/{name}", timeout=30)


def _status(name):
    r = requests.get(f"{CONNECT}/connectors/{name}/status", timeout=10)
    return r.text


def _count(topic):
    return len(topic.read(None, timeout=10)[0])


def test_snapshot_then_changes_with_soft_delete_and_postcode_district(plat, oms):
    table, topic, name = oms
    with psycopg.connect(OMS_DSN, autocommit=True) as c:
        c.cursor().executemany(
            f"insert into public.{table} (order_id, store_id, status, delivery_postcode, total_amount) "
            "values (%s, %s, %s, %s, %s)", [_order(i) for i in range(1, 501)])
    assert wait_for(lambda: _count(topic) >= 500, timeout=120), "Debezium did not deliver the snapshot"
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published", rec.get("error")
    with psycopg.connect(OMS_DSN, autocommit=True) as c:
        c.execute(f"update public.{table} set status = 'picked', updated_at = now() where order_id = 7")
        c.execute(f"update public.{table} set status = 'dispatched', updated_at = now() where order_id = 7")
        c.execute(f"delete from public.{table} where order_id = 9")
        c.execute(f"insert into public.{table} (order_id, store_id, status, delivery_postcode, total_amount) "
                  "values (501, 1, 'placed', 'M1 1AE', 5.00)")
    assert wait_for(lambda: _count(topic) >= 504, timeout=180), f"{_count(topic)} events; connector: {_status(name)}"
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published", rec.get("error")
    rows = {r["order_id"]: r for r in table_rows(plat, TABLE)}
    assert len(rows) == 501
    assert rows[7]["status"] == "dispatched"
    assert rows[9]["deleted_at"] is not None
    assert rows[501]["delivery_postcode"] == "M1" and rows[1]["delivery_postcode"] == "SW1A"


def test_events_after_the_position_are_read_once(plat, oms):
    table, topic, name = oms
    with psycopg.connect(OMS_DSN, autocommit=True) as c:
        c.cursor().executemany(
            f"insert into public.{table} (order_id, store_id, status, delivery_postcode, total_amount) "
            "values (%s, %s, %s, %s, %s)", [_order(i) for i in range(1, 51)])
    assert wait_for(lambda: _count(topic) >= 50, timeout=120)
    assert runner.run(SPEC, plat)["status"] == "published"
    assert runner.run(SPEC, plat)["status"] == "no_new_data"
    assert len(table_rows(plat, TABLE)) == 50


def test_assembled_connector_captures_only_contract_columns():
    cfg = debezium_config(Pipeline.load(SPEC))["config"]
    cols = {c.rsplit(".", 1)[1] for c in cfg["column.include.list"].split(",")}
    contract = {f.name for f in Pipeline.load(SPEC).contract.fields} - {"deleted_at"}
    assert cols == contract
    assert cfg["database.hostname"] == "${env:OMS_DB_HOST}" and "${dir:" in cfg["database.password"]
    assert json.dumps(cfg).count("password") == 1                  # only the reference, no value


def test_truncate_at_the_source_stops_the_stream(plat, oms):
    table, topic, name = oms
    with psycopg.connect(OMS_DSN, autocommit=True) as c:
        c.cursor().executemany(
            f"insert into public.{table} (order_id, store_id, status, delivery_postcode, total_amount) "
            "values (%s, %s, %s, %s, %s)", [_order(i) for i in range(1, 11)])
    assert wait_for(lambda: _count(topic) >= 10, timeout=120)
    assert runner.run(SPEC, plat)["status"] == "published"
    with psycopg.connect(OMS_DSN, autocommit=True) as c:
        c.execute(f"truncate public.{table}")
    assert wait_for(lambda: _count(topic) >= 11, timeout=180), f"no truncate event; connector: {_status(name)}"
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "failed" and "truncate" in rec["error"]
    assert len(table_rows(plat, TABLE)) == 10


def test_offset_is_not_transferred_to_another_topic(plat, kafka):
    from test_log_order_and_replay import _change

    from govingest import trusted

    topic = Topic(kafka, plat.topic("ingest-oms-orders"))
    topic.ensure(partitions=1)
    topic.append(_change("c", 1, "placed"))
    assert runner.run(SPEC, plat)["status"] == "published"
    plat.topic_prefix = "other" + uuid.uuid4().hex[:8]
    next_topic = Topic(kafka, plat.topic("ingest-oms-orders"))
    next_topic.ensure(partitions=1)
    next_topic.append(_change("u", 2, "picked"))
    rejected = runner.run(SPEC, plat)
    assert rejected["status"] == "failed" and "stream" in rejected["error"]
    assert trusted.read_committed(plat, "store-orders-p4", TABLE).to_pylist()[0]["status"] == "placed"
