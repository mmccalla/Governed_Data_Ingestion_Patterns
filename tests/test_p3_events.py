"""Kit P3 acceptance tests (Section 9.10) with the payment events example (Section 10.6).
The receiver writes to a real Kafka broker. The provider is a signing HTTP client (sim/webhooks.py)."""
import threading
import time

import pytest
from conftest import put_secret, rows_or_none, spec, table_rows

from govingest import runner
from govingest.adapters.event_receiver import serve
from govingest.buffer import Topic
from sim import webhooks

SPEC = spec("payments/payment-status/payment_events.pipeline.yaml")
TABLE = "trusted.payments.payment_events"
CURRENT, NEXT = "whsec-current", "whsec-next"


def _receiver(conf, topic, secrets=(CURRENT, NEXT)):
    srv = serve(Topic(conf, topic), list(secrets), 300, 0, partition_key="order_id")
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}/hooks/payments"


@pytest.fixture()
def receiver(plat, kafka):
    put_secret(plat, "prod/payments/webhook-current", CURRENT)
    put_secret(plat, "prod/payments/webhook-next", NEXT)
    topic = Topic(kafka, plat.topic("ingest-payments-events"))
    topic.ensure(partitions=3)
    srv, url = _receiver(kafka, topic.name)
    yield url, topic
    srv.shutdown()


def test_events_publish_with_one_row_for_a_duplicate_delivery(plat, receiver):
    url, _ = receiver
    assert webhooks.send(url, CURRENT, webhooks.event("evt_1", "ORD1", "payment.succeeded", "25.00",
        "2026-11-07T09:00:00Z")) == 202
    assert webhooks.send(url, CURRENT, webhooks.event("evt_1", "ORD1", "payment.succeeded", "25.00",
        "2026-11-07T09:00:00Z")) == 202
    assert webhooks.send(url, NEXT, webhooks.event("evt_2", "ORD1", "payment.refunded", "25.00",
        "2026-11-07T10:00:00Z")) == 202
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published", rec.get("error")
    assert sorted(r["event_id"] for r in table_rows(plat, TABLE)) == ["evt_1", "evt_2"]
    assert runner.run(SPEC, plat)["status"] == "no_new_data"          # the offsets moved after publication


def test_bad_signature_and_old_timestamp_are_rejected_and_not_buffered(plat, receiver):
    url, topic = receiver
    ev = webhooks.event("evt_9", "ORD9", "payment.succeeded", "1.00", "2026-11-07T09:00:00Z")
    assert webhooks.send(url, "wrong-secret", ev) == 401
    assert webhooks.send(url, CURRENT, ev, ts=int(time.time()) - 3600) == 401
    rows, _ = topic.read(None, timeout=5)
    assert rows == []


def test_unreachable_broker_gives_no_2xx(plat, kafka):
    conf = {"bootstrap.servers": "127.0.0.1:1", "message.timeout.ms": "2000"}   # nothing listens on port 1
    srv, url = _receiver(conf, "ingest-payments-events")
    try:
        code = webhooks.send(url, CURRENT, webhooks.event("e", "O", "payment.succeeded", "1.00",
            "2026-11-07T09:00:00Z"))
    finally:
        srv.shutdown()
    assert code == 503                                                  # the provider will send again


def test_events_of_one_order_go_to_one_partition(plat, receiver):
    url, topic = receiver
    for i in range(6):
        webhooks.send(url, CURRENT, webhooks.event(f"evt_{i}", "ORD42", "payment.succeeded", "1.00",
            f"2026-11-07T09:0{i}:00Z"))
    rows, _ = topic.read(None)
    assert len(rows) == 6 and len({r["partition"] for r in rows}) == 1


def test_low_validity_blocks_publication(plat, receiver):
    url, _ = receiver
    webhooks.send(url, CURRENT, webhooks.event("evt_a", "ORD5", "payment.unknown", "5.00", "2026-11-07T09:00:00Z"))
    webhooks.send(url, CURRENT, webhooks.event("evt_c", "ORD6", "payment.succeeded", "6.00", "2026-11-07T09:02:00Z"))
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "failed" and rec["criterion_results"]["T1"] == "fail"   # 1 of 2 valid is below 0.99
    assert rows_or_none(plat, TABLE) in (None, [])


def test_key_hold_keeps_later_events_of_a_failed_order(plat, receiver):
    url, _ = receiver
    good = [webhooks.event(f"evt_{i:03d}", f"ORD{i:03d}", "payment.succeeded", "1.00", "2026-11-07T09:00:00Z") for i in
        range(250)]
    for e in good:
        webhooks.send(url, CURRENT, e)
    webhooks.send(url, CURRENT, webhooks.event("evt_bad", "ORD007", "payment.unknown", "1.00", "2026-11-07T09:01:00Z"))
    webhooks.send(url, CURRENT, webhooks.event("evt_late", "ORD007", "payment.refunded", "1.00",
        "2026-11-07T09:02:00Z"))
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published", rec.get("error")
    ids = {r["event_id"] for r in table_rows(plat, TABLE)}
    assert "evt_late" not in ids and "evt_bad" not in ids and len(ids) == 250
    assert rec["quarantine_reasons"].get("key_hold") == 1
    with pytest.raises(runner.HeldRecordsExist):
        runner.release_key(plat, "payment-events-p3", "ORD007")
