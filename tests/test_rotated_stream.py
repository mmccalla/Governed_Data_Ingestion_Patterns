import shutil
from pathlib import Path

import pytest
from test_p3_events import CURRENT, SPEC, TABLE, receiver  # noqa: F401

from govingest import residency, runner, trusted
from govingest.position import PositionStore
from govingest.spec import Pipeline
from sim import webhooks


@pytest.mark.parametrize("change", ["secret_ref", "next_secret_ref", "legacy"])
def test_resume_payment_stream(plat, receiver, tmp_path, change):  # noqa: F811
    url, _ = receiver
    spec = tmp_path / "payment" / Path(SPEC).name
    shutil.copytree(Path(SPEC).parent, spec.parent)
    store = PositionStore(plat.position_dsn)
    pipeline = Pipeline.load(spec)
    for i in (1, 2):
        event = webhooks.event(f"evt_{i}", f"ORD{i}", "payment.succeeded", "25.00", "2026-11-07T09:00:00Z")
        assert webhooks.send(url, CURRENT, event) == 202
        if i == 2:
            if change == "legacy":
                with store._conn() as c:
                    c.execute("update govingest_release set intent=intent-'stream' where pipeline_id=%s",
                              (pipeline.id,))
            else:
                ref = pipeline.spec["source"][change]
                spec.write_text(spec.read_text().replace(ref, ref + "-rotated"))
        result = runner.run(str(spec), plat)
        assert result["status"] == "published", result.get("error")
    assert store.committed_release(pipeline.id)["stream"] == residency.stream_identity(pipeline, plat)
    rows = trusted.read_committed(plat, pipeline.id, TABLE).to_pylist()
    assert sorted(r["event_id"] for r in rows) == ["evt_1", "evt_2"]
    plat.topic_prefix += "other-"
    assert runner.run(str(spec), plat)["status"] == "failed"


@pytest.mark.parametrize("field", ["broker", "topic", "host", "database", "table"])
def test_cdc_identity_change_is_refused(plat, field):
    from conftest import spec

    p = Pipeline.load(spec("oms/store-orders/orders.pipeline.yaml"))
    store = PositionStore(plat.position_dsn)
    first = residency.stream_identity(p, plat)
    store.prepare_release(p.id, "initial", {"version": 0, "position": {}, "holds": [], "release_key": None,
                                            "stream": first})
    store.compare_and_set_with_holds(p.id, 0, {}, set(), release_run_id="initial")
    if field == "broker":
        plat.kafka["bootstrap.servers"] = "localhost:22222"
    elif field == "topic":
        p.kit["topic"] += "-other"
    elif field == "table":
        p.target["table"] += "_other"
    else:
        p.spec["source"][field] = "other"
    assert not store.stream_matches(p.id, residency.stream_identity(p, plat))
