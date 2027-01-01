"""A pipeline that stops safely must also start again safely (D30).
Each test starts from a stop that had no way back before."""
import json

import pytest
from conftest import table_rows
from test_common import ERASED, SPEC, TABLE, _file, source  # noqa: F401

from govingest import residency, runner, trusted
from govingest.evidence import Recorder, chains, verify_anchored_chain
from govingest.position import PositionStore

PIPELINE = "supplier-prices-p1"


def _down(*_args, **_kwargs):
    raise ConnectionError("service unavailable")


def _change_policy(monkeypatch):
    monkeypatch.setattr(residency, "bundle_digest", lambda: "a new policy version")


def _skus(table):
    return {r["sku"] for r in table.to_pylist()}


# 1. Erasure

def test_governed_read_works_after_an_erasure_without_new_data(plat, source):  # noqa: F811
    _file(source)
    first = runner.run(SPEC, plat)
    receipt = runner.erase(SPEC, ERASED, plat)
    data = trusted.read_committed(plat, PIPELINE, TABLE)
    assert len(data) == 19 and "SKU000003" not in _skus(data)
    store = PositionStore(plat.position_dsn)
    release = store.committed_release(PIPELINE)
    assert receipt["release_restored"] and receipt["restored_release_run_id"] == release["run_id"] != first["run_id"]
    record = Recorder(plat).existing_record(PIPELINE, release["run_id"])["record"]
    assert record["carried_from_run_id"] == first["run_id"]                    # the decision is not presented as new
    assert record["policy_decision_id"] == first["policy_decision_id"] and record["count_received"] == 0
    assert not store.is_release_committed(PIPELINE, first["run_id"])           # the release with the key stays revoked
    assert runner.run(SPEC, plat)["status"] == "no_new_data"
    assert len(trusted.read_committed(plat, PIPELINE, TABLE)) == 19


def test_two_erasures_and_an_absent_key_keep_the_release(plat, source):  # noqa: F811
    _file(source)
    runner.run(SPEC, plat)
    for sku in ("SKU000003", "SKU000004", "NOT-THERE"):
        assert runner.erase(SPEC, ["SUP001", sku, "2026-11-08"], plat)["release_restored"]
    assert len(trusted.read_committed(plat, PIPELINE, TABLE)) == 18


def test_a_failed_erasure_denies_reads_and_a_repeat_restores_them(plat, source, monkeypatch):  # noqa: F811
    from pyiceberg.table.maintenance import MaintenanceTable

    _file(source)
    runner.run(SPEC, plat)
    with monkeypatch.context() as m:                                  # the rows are deleted, but not the old snapshots
        m.setattr(MaintenanceTable, "expire_snapshots", _down)
        with pytest.raises(ConnectionError):
            runner.erase(SPEC, ERASED, plat)
    with pytest.raises(ValueError, match="no committed release"):
        trusted.read_committed(plat, PIPELINE, TABLE)
    assert runner.erase(SPEC, ERASED, plat)["release_restored"]
    assert len(trusted.read_committed(plat, PIPELINE, TABLE)) == 19


def test_an_interrupted_restore_completes_in_the_next_run_after_a_policy_change(plat, source, monkeypatch):  # noqa: F811
    _file(source)
    runner.run(SPEC, plat)
    with monkeypatch.context() as m:
        m.setattr(Recorder, "complete", _down)
        assert not runner.erase(SPEC, ERASED, plat)["release_restored"]
    _change_policy(monkeypatch)
    assert runner.run(SPEC, plat)["status"] == "published"
    assert len(trusted.read_committed(plat, PIPELINE, TABLE)) == 19


def test_erasure_does_not_release_rows_that_no_release_contains(plat, source):  # noqa: F811
    _file(source)
    runner.run(SPEC, plat)
    _file(source, supplier="SUP002")
    with pytest.raises(runner.SimulatedCrash):
        runner.run(SPEC, plat, crash_after=10)                        # main has 40 rows, the release has 20
    assert runner.erase(SPEC, ERASED, plat)["release_restored"]
    assert len(trusted.read_committed(plat, PIPELINE, TABLE)) == 19
    assert runner.run(SPEC, plat)["status"] == "published"            # the source position did not move
    assert len(trusted.read_committed(plat, PIPELINE, TABLE)) == 39


def test_erasure_does_not_release_a_table_that_another_writer_changed(plat, source):  # noqa: F811
    _file(source)
    runner.run(SPEC, plat)
    trusted.catalog(plat).load_table(trusted.ident(TABLE)).delete("sku = 'SKU000005'")
    receipt = runner.erase(SPEC, ERASED, plat)
    assert receipt["rows_deleted"] == 1 and not receipt["release_restored"]
    assert "main" in receipt["release_not_restored_reason"]
    with pytest.raises(ValueError, match="no committed release"):
        trusted.read_committed(plat, PIPELINE, TABLE)


# 2. Changed policy, contract or settings

@pytest.mark.parametrize("method", ["complete", "start_of_publish"])
def test_changed_binding_abandons_the_old_candidate_and_processes_again(plat, source, monkeypatch, method):  # noqa: F811
    _file(source)
    with monkeypatch.context() as m:
        if method == "complete":
            m.setattr(Recorder, "complete", _down)                    # main moved, no release
        else:
            m.setattr(trusted, "publish", _down)                      # main did not move
        old = runner.run(SPEC, plat)
    assert old["status"] == "published_post_step_error"
    _change_policy(monkeypatch)
    new = runner.run(SPEC, plat)
    assert new["status"] == "published" and new["run_id"] != old["run_id"]
    assert len(trusted.read_committed(plat, PIPELINE, TABLE)) == 20
    record = next(e["record"] for e in chains(plat)[PIPELINE] if e["record"]["status"] == "release_abandoned")
    assert record["abandoned_run_id"] == old["run_id"] and record["reason"]
    assert set(trusted.catalog(plat).load_table(trusted.ident(TABLE)).metadata.refs) == {"main"}


def test_abandoned_candidate_does_not_change_what_consumers_read(plat, source, monkeypatch):  # noqa: F811
    _file(source)
    runner.run(SPEC, plat)
    _file(source, supplier="SUP002")
    with pytest.raises(runner.SimulatedCrash):
        runner.run(SPEC, plat, crash_after=10)
    _change_policy(monkeypatch)
    with monkeypatch.context() as m:
        m.setattr(runner.protect, "decide", _down)                    # the new attempt fails after the abandonment
        assert runner.run(SPEC, plat)["status"] == "failed"
    assert len(table_rows(plat, TABLE)) == 20
    assert len(trusted.read_committed(plat, PIPELINE, TABLE)) == 20
    assert runner.run(SPEC, plat)["status"] == "published"
    assert len(trusted.read_committed(plat, PIPELINE, TABLE)) == 40


def test_changed_binding_abandons_an_empty_checkpoint(plat, source, monkeypatch):  # noqa: F811
    _file(source)
    runner.run(SPEC, plat)
    with monkeypatch.context() as m:
        m.setattr(Recorder, "complete_without_data", _down)
        assert runner.run(SPEC, plat)["status"] == "checkpoint_pending"
    _change_policy(monkeypatch)
    assert runner.run(SPEC, plat)["status"] == "no_new_data"


def test_changed_binding_with_an_unknown_main_stays_blocked_and_gives_the_reason(plat, source, monkeypatch):  # noqa: F811
    _file(source)
    with pytest.raises(runner.SimulatedCrash):
        runner.run(SPEC, plat, crash_after=10)
    trusted.catalog(plat).load_table(trusted.ident(TABLE)).delete("sku = 'SKU000005'")
    _change_policy(monkeypatch)
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published_post_step_error" and "main" in rec["error"]
    assert PositionStore(plat.position_dsn).pending_release(PIPELINE) is not None


# 3. Lost evidence position

def test_failed_run_that_lost_its_evidence_position_does_not_block_the_pipeline(plat, source, monkeypatch):  # noqa: F811
    _file(source)
    with monkeypatch.context() as m:
        m.setattr(runner.protect, "decide", _down)
        m.setattr(PositionStore, "advance_evidence_head", _down)
        with pytest.raises(ConnectionError):
            runner.run(SPEC, plat)
    assert runner.run(SPEC, plat)["status"] == "published"
    assert [e["record"]["status"] for e in chains(plat)[PIPELINE]] == ["failed", "published"]
    assert verify_anchored_chain(plat, PositionStore(plat.position_dsn).evidence_heads()) == {PIPELINE: True}


def test_governed_read_works_while_the_last_evidence_position_is_lost(plat, source, monkeypatch):  # noqa: F811
    _file(source)
    runner.run(SPEC, plat)
    _file(source, supplier="SUP002")
    with monkeypatch.context() as m:
        m.setattr(runner.protect, "decide", _down)
        m.setattr(PositionStore, "advance_evidence_head", _down)
        with pytest.raises(ConnectionError):
            runner.run(SPEC, plat)
    assert len(trusted.read_committed(plat, PIPELINE, TABLE)) == 20


@pytest.mark.parametrize("change", ["announced", "changed"])
def test_a_tail_that_the_database_did_not_announce_is_never_accepted(plat, change, monkeypatch):
    r = Recorder(plat)
    r.record({"pipeline_id": "synthetic", "run_id": "a"})
    with monkeypatch.context() as m:
        m.setattr(PositionStore, "advance_evidence_head", _down)
        with pytest.raises(ConnectionError):
            r.record({"pipeline_id": "synthetic", "run_id": "b"})
    key = "records/synthetic/0000000001.json"
    if change == "announced":                                         # a valid chain entry, but another record
        from govingest.evidence import _entry
        first = json.loads(plat.evidence.get("records/synthetic/0000000000.json"))
        body = _entry({"pipeline_id": "synthetic", "run_id": "forged"}, 1, first["record_hash"])
    else:
        body = json.loads(plat.evidence.get(key))
        body["record"]["run_id"] = "forged"
    plat.evidence.delete(key)
    plat.evidence.create(key, json.dumps(body).encode())
    with pytest.raises(RuntimeError, match="durable head"):
        r.record({"pipeline_id": "synthetic", "run_id": "c"})
