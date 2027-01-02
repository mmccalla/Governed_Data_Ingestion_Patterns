"""Behavioral probes for the nine recovery and verification boundaries."""
import json
import uuid

import pytest
from test_common import SPEC, TABLE, _file, source  # noqa: F401
from test_interrupted_erase import P, unavailable
from test_locations import _items, cloud  # noqa: F401
from test_p3_events import SPEC as PAYMENTS

from govingest import cli, protect, residency, runner, trusted
from govingest.evidence import Recorder
from govingest.position import PositionConflict, PositionStore


def test_erasure_blocks_cas(plat):
    store = PositionStore(plat.position_dsn)
    store.suppress_and_revoke(P, "token")
    store.prepare_release(P, "new", {"version": 0, "position": {}, "holds": [], "release_key": None,
                                     "record": {}})
    with pytest.raises(PositionConflict, match="erasure pending"):
        store.compare_and_set_with_holds(P, 0, {}, set(), release_run_id="new")
    assert store.get(P) == (None, 0) and store.pending_release(P)
    assert store.erasure_work(P) and store.committed_release(P) is None


def test_retry_denied_before_candidate_move(plat, source, monkeypatch):  # noqa: F811
    _file(source)
    with monkeypatch.context() as m:
        m.setattr(trusted, "publish", unavailable)
        assert runner.run(SPEC, plat)["status"] == "published_post_step_error"
    store = PositionStore(plat.position_dsn)
    pending = store.pending_release(P)
    monkeypatch.setattr(protect, "decide", unavailable)
    assert runner.run(SPEC, plat)["status"] != "published"
    table = trusted.catalog(plat).load_table(trusted.ident(TABLE))
    assert table.metadata.refs["main"].snapshot_id == pending["base"]
    assert store.committed_release(P) is None


def test_invalid_authorization(plat, source, monkeypatch):  # noqa: F811
    _file(source)
    assert runner.run(SPEC, plat)["status"] == "published"
    intent = PositionStore(plat.position_dsn).committed_release(P)
    intent["authorization"]["publish"]["input_sha256"] = "different"
    monkeypatch.setattr(PositionStore, "committed_release", lambda *_: intent)
    with pytest.raises(ValueError, match="authorization differs"):
        trusted.committed_receipt(plat, P, TABLE)


def test_revoked_during_checks(plat, source, monkeypatch):  # noqa: F811
    _file(source)
    assert runner.run(SPEC, plat)["status"] == "published"
    original = Recorder.verify_complete

    def revoke(*args, **kwargs):
        valid = original(*args, **kwargs)
        PositionStore(plat.position_dsn).suppress_and_revoke(P, "token")
        return valid

    monkeypatch.setattr(Recorder, "verify_complete", revoke)
    with pytest.raises(ValueError, match="release revoked"):
        trusted.committed_receipt(plat, P, TABLE)


def test_change_during_read(plat, source, monkeypatch):  # noqa: F811
    _file(source)
    assert runner.run(SPEC, plat)["status"] == "published"
    original = trusted.committed_snapshot
    first = original(plat, P, TABLE)

    def advance(*args):
        snapshot = original(*args)
        if snapshot == first:
            _file(source, supplier="SUP002")
            assert runner.run(SPEC, plat)["status"] == "published"
        return snapshot

    monkeypatch.setattr(trusted, "committed_snapshot", advance)
    with pytest.raises(ValueError, match="release changed while reading"):
        trusted.read_committed(plat, P, TABLE)


def test_replay_during_erasure(plat):
    plat.quarantine.put("key_hold/payment-events-p3/run/key_hold.jsonl", b'{"order_id":"ORD1"}')
    PositionStore(plat.position_dsn).suppress_and_revoke("payment-events-p3", "token")
    with pytest.raises(runner.RunBlocked, match="erasure pending"):
        runner.replay(PAYMENTS, "ORD1", plat)


def test_release_key_during_erasure(plat):
    store = PositionStore(plat.position_dsn)
    store.compare_and_set_with_holds("payment-events-p3", 0, {}, {"ORD1"})
    store.suppress_and_revoke("payment-events-p3", "token")
    with pytest.raises(runner.RunBlocked, match="pending release"):
        runner.release_key(plat, "payment-events-p3", "ORD1", force=True)
    assert store.held_keys("payment-events-p3") == {"ORD1"}


def test_other_approved_region(cloud):  # noqa: F811
    p, plat, write = cloud
    items = _items()
    assert "uksouth" in p.spec["regions"] and plat.region != "uksouth"
    items["logs"]["region"] = "uksouth"
    write(items)
    with pytest.raises(residency.ResidencyDenied):
        residency.require(p, plat)


def test_unknown_reject_pipeline(plat, capsys):
    run_id = str(uuid.uuid4())
    Recorder(plat).record({"pipeline_id": "unknown", "run_id": run_id, "status": "failed",
                           "count_quarantined": 1, "criterion_results": {"T1": "fail"},
                           "policy_decision_id": str(uuid.uuid4())})
    row = {"record": {"event_type": "bad"}, "reasons": ["invalidValues:event_type"]}
    plat.quarantine.put(f"unknown/{run_id}/bad.jsonl", json.dumps(row).encode())
    assert cli.main(["verify-reject", "--pipeline", "unknown", "--expected-quarantined", "1",
                     "--expected-failed-criterion", "T1", "--expected-event-type", "bad",
                     "--expected-trusted-rows", "0"]) == 1
    assert "unknown pipeline" in capsys.readouterr().out
