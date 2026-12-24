"""Order of change events (P4).

These tests need exact control of the log content. Thus they use an in-memory log with the read() contract of
buffer.Topic. test_p4_cdc.py uses a real broker."""
import pytest
from conftest import spec, table_rows

from govingest import runner
from govingest.adapters import log_capture

P4 = spec("oms/store-orders/orders.pipeline.yaml")


@pytest.fixture()
def log(monkeypatch):
    events: list[dict] = []

    class MemoryTopic:
        def __init__(self, conf, name):
            pass

        def read(self, position, max_records=100_000, timeout=30.0):
            start = int((position or {}).get("0", 0))
            rows = [{"partition": 0, "offset": start + i, "key": None, "value": v}
                    for i, v in enumerate(events[start:start + max_records])]
            return rows, {"0": start + len(rows)}

    monkeypatch.setattr(log_capture, "Topic", MemoryTopic)
    return events


def _change(op, lsn, status, updated_at="2026-11-07T09:00:00Z", ts_ms=1794042000000):
    row = {"order_id": 1, "store_id": 1, "status": status, "delivery_postcode": "SW1A 1AA", "total_amount": "1.00",
           "updated_at": updated_at}
    return {"op": op, "before": None if op == "c" else row, "after": None if op == "d" else row,
            "source": {"table": "orders", "lsn": lsn, "txId": lsn, "ts_ms": ts_ms}}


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
