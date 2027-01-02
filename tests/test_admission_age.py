import datetime as dt
import json
from threading import Thread
from unittest.mock import Mock

import pytest
import requests
from conftest import spec
from test_locations import cloud  # noqa: F401

from govingest import residency
from govingest.adapters.event_receiver import serve
from govingest.spec import Pipeline
from sim import webhooks


@pytest.mark.parametrize("age", [61, 1440, -60, None, "bad"])
def test_receiver_record_age(cloud, age, monkeypatch):  # noqa: F811
    _, plat, write = cloud
    write()
    data = json.loads(residency.RECORD.read_bytes())
    if age is None:
        del data["checked_at"]
    elif isinstance(age, int):
        data["checked_at"] = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=age)).isoformat()
    else:
        data["checked_at"] = age
    residency.RECORD.write_text(json.dumps(data))
    p = Pipeline.load(spec("payments/payment-status/payment_events.pipeline.yaml"))
    sink = Mock()
    reader = Mock(side_effect=AssertionError("unexpected provider access"))
    monkeypatch.setitem(residency.READERS, "gs", reader)
    server = serve(sink, ["synthetic"], 300, 0, admit=lambda: residency.require(p, plat))
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}"
        event = webhooks.event("evt_1", "ORD1", "payment.succeeded", "25.00", "2026-11-07T09:00:00Z")
        result = requests.get(url + "/healthz", timeout=3).status_code, webhooks.send(
            url + "/hooks/payments", "synthetic", event)
        allowed = age in (61, 1440)
        assert result == ((200, 202) if allowed else (503, 503))
        assert sink.append.call_count == int(allowed)
        reader.assert_not_called()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)
