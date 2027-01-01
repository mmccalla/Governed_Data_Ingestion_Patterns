"""Order of change events (P4) and replay of held events (P3).

These tests need exact control of the log content and of the moment when a second run starts. Thus they use an
in-memory log with the read() contract of buffer.Topic. test_p3_events.py and test_p4_cdc.py use a real broker."""
import shutil
import threading

import pytest
from conftest import REPO, spec, table_rows

from govingest import quarantine, runner
from govingest.adapters import event_receiver, log_capture
from govingest.position import PositionConflict, PositionStore

P3 = spec("payments/payment-status/payment_events.pipeline.yaml")
P4 = spec("oms/store-orders/orders.pipeline.yaml")
P3_ID, P3_TABLE = "payment-events-p3", "trusted.payments.payment_events"


class Log(list):
    """The events of one partition. first is the oldest offset. A faulty reader does not give the lost offsets."""
    first = 0
    lost: frozenset = frozenset()


@pytest.fixture()
def log(monkeypatch):
    events = Log()

    class MemoryTopic:
        def __init__(self, conf, name):
            pass

        def read(self, position, max_records=100_000, timeout=30.0):
            start = int((position or {}).get("0", events.first))
            batch = list(enumerate(events[start - events.first:], start))[:max_records]
            self.start_offsets = {"0": start}
            rows = [{"partition": 0, "offset": o, "key": None, "value": v} for o, v in batch if o not in events.lost]
            return rows, {"0": start + len(batch)}

    monkeypatch.setattr(event_receiver, "Topic", MemoryTopic)
    monkeypatch.setattr(log_capture, "Topic", MemoryTopic)
    return events


def _change(op, lsn, status, updated_at="2026-11-07T09:00:00Z", ts_ms=1794042000000):
    row = {"order_id": 1, "store_id": 1, "status": status, "delivery_postcode": "SW1A 1AA", "total_amount": "1.00",
           "updated_at": updated_at}
    return {"op": op, "before": None if op == "c" else row, "after": None if op == "d" else row,
            "source": {"table": "orders", "lsn": lsn, "txId": lsn, "ts_ms": ts_ms}}


def _payment(event_id, order, event_type="payment.succeeded", time="2026-11-07T09:00:00Z"):
    return {"event": {"specversion": "1.0", "id": event_id, "source": "s", "type": event_type, "time": time,
                      "data": {"order_id": order, "payment_id": "p", "amount": "1.00", "currency": "GBP"}}}


def test_later_change_applies_when_the_source_clock_moves_back(plat, log):
    log.append(_change("c", 1, "placed", updated_at="2026-11-07T09:00:00Z"))
    assert runner.run(P4, plat)["status"] == "published"
    log.append(_change("u", 2, "dispatched", updated_at="2026-11-07T08:59:59Z"))
    assert runner.run(P4, plat)["status"] == "published"
    assert table_rows(plat, "trusted.oms.orders")[0]["status"] == "dispatched"


def test_delete_applies_when_the_row_has_a_later_application_time(plat, log):
    log.append(_change("c", 1, "placed", updated_at="2027-01-01T00:00:00Z"))
    assert runner.run(P4, plat)["status"] == "published"
    log.append(_change("d", 2, "placed", updated_at="2027-01-01T00:00:00Z"))
    assert runner.run(P4, plat)["status"] == "published"
    assert table_rows(plat, "trusted.oms.orders")[0]["deleted_at"] is not None


@pytest.fixture()
def held_order(plat, log):
    """Order O7 has a failed event, then one held event h1."""
    log.extend(_payment(f"e{i}", f"O{i}") for i in range(250))
    log.append(_payment("bad", "O7", "payment.unknown", "2026-11-07T09:01:00Z"))
    log.append(_payment("h1", "O7", time="2026-11-07T09:02:00Z"))
    assert runner.run(P3, plat)["quarantine_reasons"]["key_hold"] == 1
    return log


def _held(plat):
    return [r["event_id"] for r in quarantine.list_key_hold(plat, P3_ID, "order_id", "O7")]


def test_event_that_arrives_during_replay_is_not_lost(plat, held_order, monkeypatch):
    """A scheduled run starts after replay reads the held events and before replay publishes them."""
    second: dict = {}
    original = quarantine.list_key_hold

    def list_then_start_run(*args):
        records = original(*args)
        if not second:
            held_order.extend(_payment(f"x{i}", f"X{i}") for i in range(250))
            held_order.append(_payment("h2", "O7", time="2026-11-07T09:03:00Z"))
            second["thread"] = threading.Thread(target=lambda: second.update(rec=runner.run(P3, plat)))
            second["thread"].start()
            second["thread"].join(timeout=5)
        return records

    monkeypatch.setattr(quarantine, "list_key_hold", list_then_start_run)
    assert runner.replay(P3, "O7", plat)["status"] == "published"
    second["thread"].join(timeout=60)
    assert second["rec"]["status"] == "published", second["rec"].get("error")
    ids = {r["event_id"] for r in table_rows(plat, P3_TABLE)}
    assert {"h1", "h2"} <= ids and _held(plat) == []


def test_replay_keeps_held_events_when_the_position_does_not_move(plat, held_order, monkeypatch):
    original = PositionStore.compare_and_set_with_holds

    def conflict(self, pipeline_id, *args, **kwargs):
        raise PositionConflict(pipeline_id)

    monkeypatch.setattr(PositionStore, "compare_and_set_with_holds", conflict)
    assert runner.replay(P3, "O7", plat)["status"] == "published_post_step_error"
    assert _held(plat) == ["h1"]
    monkeypatch.setattr(PositionStore, "compare_and_set_with_holds", original)
    assert runner.replay(P3, "O7", plat)["status"] == "published"
    assert _held(plat) == [] and PositionStore(plat.position_dsn).held_keys(P3_ID) == set()
    assert "h1" in {r["event_id"] for r in table_rows(plat, P3_TABLE)}


def test_held_events_do_not_decrease_validity(plat, held_order):
    held_order.append(_payment("h2", "O7", time="2026-11-07T09:05:00Z"))
    held_order.extend(_payment(f"n{i}", f"N{i}") for i in range(9))
    rec = runner.run(P3, plat)
    assert rec["status"] == "published", rec.get("error")
    assert rec["count_passed"] == 9 and _held(plat) == ["h1", "h2"]


def test_denied_run_does_not_copy_held_events(plat, held_order):
    held_order.append(_payment("h2", "O7", time="2026-11-07T09:05:00Z"))
    held_order.append(_payment("bad2", "O8", "payment.unknown"))
    for _ in range(2):
        assert runner.run(P3, plat)["criterion_results"]["T1"] == "fail"
    assert _held(plat) == ["h1"]


def test_payload_cannot_replace_the_event_id(plat, log):
    for i in range(3):
        event = _payment(f"e{i}", "O1")
        event["event"]["data"]["event_id"] = "SAME"
        log.append(event)
    assert runner.run(P3, plat)["status"] == "published"
    assert sorted(r["event_id"] for r in table_rows(plat, P3_TABLE)) == ["e0", "e1", "e2"]


def test_hard_delete_publishes(plat, log, tmp_path):
    source = REPO / "products/oms/store-orders"
    for name in ("orders.odcs.yaml", "product.odps.yaml"):
        shutil.copy(source / name, tmp_path / name)
    text = (source / "orders.pipeline.yaml").read_text().replace("soft_delete", "hard_delete")
    hard = tmp_path / "orders.pipeline.yaml"
    hard.write_text(text)
    log.append(_change("c", 1, "placed"))
    assert runner.run(hard, plat)["status"] == "published"
    log.append(_change("d", 2, "placed"))
    rec = runner.run(hard, plat)
    assert rec["status"] == "published", rec.get("error")
    assert table_rows(plat, "trusted.oms.orders") == []


def test_truncate_stops_the_stream(plat, log):
    log.append(_change("c", 1, "placed"))
    assert runner.run(P4, plat)["status"] == "published"
    source = {"table": "orders", "lsn": 2, "txId": 2, "ts_ms": 1}
    log.append({"op": "t", "before": None, "after": None, "source": source})
    rec = runner.run(P4, plat)
    assert rec["status"] == "failed" and "truncate" in rec["error"]
    assert len(table_rows(plat, "trusted.oms.orders")) == 1


def _t5(rec):
    return next(c for c in rec["reconciliation"]["checks"] if c["check"] == "source_total_equals_received")


@pytest.mark.parametrize("lost", [{0}, {5}, {9}])
def test_event_that_the_p3_reader_loses_fails_t5(plat, log, lost):
    log.extend(_payment(f"e{i}", f"O{i}") for i in range(10))
    log.lost = lost
    rec = runner.run(P3, plat)
    assert rec["status"] == "failed" and rec["criterion_results"]["T5"] == "fail", rec
    assert (_t5(rec)["expected"], _t5(rec)["actual"]) == (10, 9)
    log.lost = frozenset()
    assert runner.run(P3, plat)["status"] == "published"            # the position did not move
    assert len(table_rows(plat, P3_TABLE)) == 10


def test_change_that_the_p4_reader_loses_fails_t5(plat, log):
    log.extend([_change("c", 1, "placed"), _change("u", 2, "picked"), _change("u", 3, "dispatched")])
    log.lost = {2}
    rec = runner.run(P4, plat)
    assert rec["status"] == "failed" and rec["criterion_results"]["T5"] == "fail", rec


def test_reader_that_loses_all_events_does_not_move_the_position(plat, log):
    log.extend(_payment(f"e{i}", f"O{i}") for i in range(3))
    log.lost = {0, 1, 2}
    rec = runner.run(P3, plat)
    assert rec["status"] == "failed" and "3 records" in rec["error"]
    assert PositionStore(plat.position_dsn).get(P3_ID)[0] is None


def test_total_starts_at_the_oldest_offset_of_the_topic(plat, log):
    log.first = 40                                                    # retention removed offsets 0 to 39
    log.extend(_payment(f"e{i}", f"O{i}") for i in range(3))
    assert runner.run(P3, plat)["status"] == "published"


def test_tombstones_and_heartbeats_are_not_part_of_the_p4_total(plat, log):
    heartbeat = {"op": "u", "before": None, "after": {"id": 1}, "source": {"table": "govingest_heartbeat", "lsn": 3}}
    log.extend([_change("c", 1, "placed"), None, heartbeat])
    rec = runner.run(P4, plat)
    assert rec["status"] == "published" and _t5(rec)["expected"] == 1
    log.append(None)
    assert runner.run(P4, plat)["status"] == "no_new_data"


@pytest.mark.parametrize("message", [{"__raw_decode_error__": True, "raw": "x"}, {"note": "no operation"}])
def test_p4_message_that_is_not_a_change_event_stops_the_stream(plat, log, message):
    log.extend([_change("c", 1, "placed"), message])
    rec = runner.run(P4, plat)
    assert rec["status"] == "failed" and "not a change event" in rec["error"]


BAD_CHANGE = {"note": "no operation"}
TRUNCATE = {"op": "t", "before": None, "after": None, "source": {"table": "orders", "lsn": 2, "txId": 2, "ts_ms": 1}}


@pytest.mark.parametrize("bad", [BAD_CHANGE, TRUNCATE, {**_change("u", 2, "picked"), "after": {"other": 1}}])
def test_operator_can_skip_one_message_with_evidence(plat, log, bad):
    log.extend([_change("c", 1, "placed"), bad, _change("u", 3, "dispatched")])
    assert runner.run(P4, plat)["status"] == "failed"
    rec = runner.run(P4, plat, skip=["0:1"], reason="ticket OPS-1: the source sent a wrong message")
    assert rec["status"] == "published", rec.get("error")
    assert rec["skipped"] == ["0:1"] and "OPS-1" in rec["skip_reason"]
    assert rec["count_received"] == 3 and rec["count_quarantined"] == 1
    assert table_rows(plat, "trusted.oms.orders")[0]["status"] == "dispatched"
    assert any("skipped_by_operator" in k for k in plat.quarantine.list("store-orders-p4/"))
    assert runner.run(P4, plat)["status"] == "no_new_data"


def test_skip_of_the_only_message_moves_the_position(plat, log):
    log.append(BAD_CHANGE)
    rec = runner.run(P4, plat, skip=["0:0"], reason="ticket OPS-2")
    assert rec["status"] == "no_new_data" and rec["skipped"] == ["0:0"]
    log.append(_change("c", 1, "placed"))
    assert runner.run(P4, plat)["status"] == "published"


def test_unknown_field_in_an_event_names_its_position_and_can_be_skipped(plat, log):
    drift = _payment("e1", "O1")
    drift["event"]["data"]["new_field"] = 1
    log.extend([_payment("e0", "O0"), drift, _payment("e2", "O2")])
    rec = runner.run(P3, plat)
    assert rec["status"] == "failed" and "new_field" in rec["error"] and "0:1" in rec["error"]
    assert runner.run(P3, plat, skip=["0:1"], reason="ticket OPS-3")["status"] == "published"
    assert {r["event_id"] for r in table_rows(plat, P3_TABLE)} == {"e0", "e2"}


@pytest.mark.parametrize(("skip", "reason", "text"), [
    (["0:1"], "", "reason"), (["0:9"], "ticket", "0:9 is not in the next batch"),
    (["x"], "ticket", "partition:offset")])
def test_skip_refuses_a_request_that_is_not_complete(plat, log, skip, reason, text):
    log.extend([_change("c", 1, "placed"), BAD_CHANGE])
    rec = runner.run(P4, plat, skip=skip, reason=reason)
    assert rec["status"] == "failed" and text in rec["error"], rec["error"]
    assert PositionStore(plat.position_dsn).get("store-orders-p4")[0] is None


def test_skip_is_only_for_event_streams(plat):
    rec = runner.run(spec("crm/crm-accounts/accounts.pipeline.yaml"), plat, skip=["0:1"], reason="ticket")
    assert rec["status"] == "failed" and "P3 and P4" in rec["error"]


def test_new_kafka_offset_with_older_wal_position_does_not_overwrite(plat, log):
    log.append(_change("c", 10, "placed"))
    assert runner.run(P4, plat)["status"] == "published"
    log.append(_change("u", 12, "dispatched"))
    assert runner.run(P4, plat)["status"] == "published"
    log.extend([_change("u", 11, "picked"), _change("u", 12, "dispatched")])
    replay = runner.run(P4, plat)
    assert replay["status"] == "published", replay.get("error")
    assert replay["count_stale_cdc"] == 2
    assert table_rows(plat, "trusted.oms.orders")[0]["status"] == "dispatched"
