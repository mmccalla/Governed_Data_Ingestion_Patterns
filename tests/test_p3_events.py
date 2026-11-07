"""Kit P3 acceptance tests (Section 9.10) with the payment events example (Section 10.4)."""
import json
import threading
import time

import pytest
from conftest import rows_or_none, spec, table_rows

from govingest import runner, secrets
from govingest.adapters.event_receiver import receive, serve
from govingest.buffer import Topic
from sim import webhooks

SPEC = spec("payments/payment-status/payment_events.pipeline.yaml")
TABLE = "trusted.payments.payment_events"
CURRENT, NEXT = "whsec-current", "whsec-next"


@pytest.fixture()
def receiver(ws):
    secrets.put("prod/payments/webhook-current", CURRENT, ws)
    secrets.put("prod/payments/webhook-next", NEXT, ws)
    topic = Topic(ws, "ingest-payments-events")
    srv = serve(topic, [CURRENT, NEXT], 300, 0)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_address[1]}/hooks/payments", topic
    srv.shutdown()


def test_events_publish_with_latest_status_per_order(ws, receiver):
    url, _ = receiver
    assert webhooks.send(url, CURRENT, webhooks.event("evt_1", "ORD1", "payment.succeeded", "25.00", "2026-11-07T09:00:00Z")) == 202
    assert webhooks.send(url, CURRENT, webhooks.event("evt_1", "ORD1", "payment.succeeded", "25.00", "2026-11-07T09:00:00Z")) == 202
    assert webhooks.send(url, NEXT, webhooks.event("evt_2", "ORD1", "payment.refunded", "25.00", "2026-11-07T10:00:00Z")) == 202
    rec = runner.run(SPEC, ws)
    assert rec["status"] == "published", rec.get("error")
    rows = table_rows(ws, TABLE)
    assert sorted(r["event_id"] for r in rows) == ["evt_1", "evt_2"]           # duplicate delivery gives one row


def test_bad_signature_and_old_timestamp_are_rejected_and_not_buffered(ws, receiver):
    url, topic = receiver
    ev = webhooks.event("evt_9", "ORD9", "payment.succeeded", "1.00", "2026-11-07T09:00:00Z")
    assert webhooks.send(url, "wrong-secret", ev) == 401
    assert webhooks.send(url, CURRENT, ev, ts=int(time.time()) - 3600) == 401
    assert topic.end_offset() == 0


def test_buffer_failure_gives_no_2xx(ws, receiver, monkeypatch):
    url, topic = receiver
    monkeypatch.setattr(Topic, "append", lambda self, r: (_ for _ in ()).throw(OSError("disk")))
    assert webhooks.send(url, CURRENT, webhooks.event("e", "O", "payment.succeeded", "1.00", "2026-11-07T09:00:00Z")) == 503


def test_low_validity_blocks_publication(ws, receiver):
    url, _ = receiver
    webhooks.send(url, CURRENT, webhooks.event("evt_a", "ORD5", "payment.unknown", "5.00", "2026-11-07T09:00:00Z"))
    webhooks.send(url, CURRENT, webhooks.event("evt_c", "ORD6", "payment.succeeded", "6.00", "2026-11-07T09:02:00Z"))
    rec = runner.run(SPEC, ws)
    assert rec["status"] == "failed" and rec["criterion_results"]["T1"] == "fail"   # 1 of 2 valid is below 0.99


def test_poison_event_holds_later_events_for_the_same_key(ws, receiver):
    url, _ = receiver
    webhooks.send(url, CURRENT, webhooks.event("evt_a", "ORD5", "payment.unknown", "5.00", "2026-11-07T09:00:00Z"))
    webhooks.send(url, CURRENT, webhooks.event("evt_b", "ORD5", "payment.succeeded", "5.00", "2026-11-07T09:01:00Z"))
    for i in range(250):                                   # 250 good events: validity 250/252 meets 0.99
        webhooks.send(url, CURRENT, webhooks.event(f"evt_g{i}", f"ORDG{i}", "payment.succeeded", "6.00", "2026-11-07T09:02:00Z"))
    rec = runner.run(SPEC, ws)
    assert rec["status"] == "published", rec.get("error")
    assert rec["quarantine_reasons"] == {"invalidValues": 1, "key_hold": 1}
    assert "evt_b" not in {r["event_id"] for r in table_rows(ws, TABLE)}
    runner.release_key(ws, "payment-events-p3", "ORD5")
    webhooks.send(url, CURRENT, webhooks.event("evt_d", "ORD5", "payment.succeeded", "5.00", "2026-11-07T09:05:00Z"))
    runner.run(SPEC, ws)
    assert "evt_d" in {r["event_id"] for r in table_rows(ws, TABLE)}


def test_card_number_field_stops_the_batch(ws, receiver):
    url, _ = receiver
    webhooks.send(url, CURRENT, webhooks.event("evt_x", "ORD7", "payment.succeeded", "7.00", "2026-11-07T09:00:00Z",
                                               card_number="4111111111111111"))
    rec = runner.run(SPEC, ws)
    assert rec["status"] == "failed" and "schema_drift" in rec["error"]
    assert rows_or_none(ws, TABLE) in (None, [])
