"""Common acceptance tests (Section 9.14). They use the P1 kit with an object store source."""
import datetime as dt
import json
import threading
from decimal import Decimal

import pytest
from conftest import rows_or_none, spec, table_rows

from govingest import landing, quarantine, runner, trusted
from govingest.evidence import chains, verify_chain
from govingest.platform import AlreadyExists
from govingest.position import PositionStore
from govingest.spec import Pipeline
from sim import suppliers

SPEC = spec("buying/supplier-costs/supplier_prices.pipeline.yaml")
TABLE = "trusted.buying.supplier_prices"


@pytest.fixture(autouse=True)
def source(plat, monkeypatch):
    root = plat.tmp / "supplier-bucket"
    monkeypatch.setenv("SUPPLIER_SFTP_URL", f"file://{root}")
    return root


def _file(root, n=20, supplier="SUP001"):
    suppliers.write_file(root, supplier, "2026-11-08", suppliers.rows(supplier, "2026-11-08", n))


def test_crash_before_publication_changes_nothing(plat, source):
    _file(source)
    with pytest.raises(runner.SimulatedCrash):
        runner.run(SPEC, plat, crash_after=7)
    assert rows_or_none(plat, TABLE) == []                    # main has the init snapshot only
    assert PositionStore(plat.position_dsn).get("supplier-prices-p1") == (None, 0)
    assert runner.run(SPEC, plat)["status"] == "published"
    assert len(table_rows(plat, TABLE)) == 20


def test_crash_after_publication_rerun_adds_no_duplicates(plat, source):
    _file(source)
    with pytest.raises(runner.SimulatedCrash):
        runner.run(SPEC, plat, crash_after=10)
    assert len(table_rows(plat, TABLE)) == 20
    store = PositionStore(plat.position_dsn)
    assert store.get("supplier-prices-p1") == (None, 0)   # position did not move
    pending = store.pending_release("supplier-prices-p1")
    assert pending is not None and store.committed_release("supplier-prices-p1") is None
    with pytest.raises(ValueError, match="no committed release"):
        trusted.read_committed(plat, "supplier-prices-p1", TABLE)
    resumed = runner.run(SPEC, plat)
    assert resumed["status"] == "published" and resumed["run_id"] == pending["run_id"]
    assert store.committed_release("supplier-prices-p1")["snapshot"] == pending["snapshot"]
    assert store.pending_release("supplier-prices-p1") is None
    assert len(trusted.read_committed(plat, "supplier-prices-p1", TABLE)) == 20
    assert len(table_rows(plat, TABLE)) == 20


def test_publish_conflict_when_main_moves(plat, source):
    _file(source)
    runner.run(SPEC, plat)
    p = Pipeline.load(SPEC)
    row = dict(table_rows(plat, TABLE)[0])
    staged = trusted.stage(plat, p.contract, TABLE, "run-a", [{**row, "cost_price": Decimal("9.0000")}], [], None, {})
    other = trusted.stage(plat, p.contract, TABLE, "run-b", [{**row, "cost_price": Decimal("8.0000")}], [], None, {})
    trusted.publish(plat, other)
    with pytest.raises(trusted.PublishConflict):
        trusted.publish(plat, staged)


def test_landing_object_is_write_once(plat, source):
    _file(source)
    rec = runner.run(SPEC, plat)
    with pytest.raises(AlreadyExists):
        landing.land(plat, "suppliers", "supplier-prices-p1", rec["run_id"], "SUP001/out/prices_20261108.csv.gz", b"x",
            {})


def test_evidence_has_eight_criteria_lineage_and_intact_chain(plat, source):
    _file(source)
    rec = runner.run(SPEC, plat)
    assert set(rec["criterion_results"]) == {f"T{i}" for i in range(1, 9)}
    keys = plat.evidence.list(f"openlineage/supplier-prices-p1/{rec['run_id']}/")
    assert [k.rsplit("/", 1)[1] for k in keys] == ["COMPLETE.json", "START.json"]
    complete = json.loads(plat.evidence.get(keys[0]))
    assert complete["run"]["facets"]["trustCriteria"]["criteria"]["T5"] == "pass"
    assert "dataQualityAssertions" in complete["inputs"][0]["inputFacets"]
    assert verify_chain(plat) == {"supplier-prices-p1": True}


def test_evidence_record_cannot_be_overwritten_and_a_change_breaks_the_chain(plat, source):
    _file(source)
    runner.run(SPEC, plat)
    _file(source, n=5, supplier="SUP002")
    runner.run(SPEC, plat)
    first_key = plat.evidence.list("records/supplier-prices-p1/")[0]
    first = json.loads(plat.evidence.get(first_key))
    first["record"]["count_received"] = 999
    with pytest.raises(AlreadyExists):                          # write-once: the store refuses the change
        plat.evidence.create(first_key, json.dumps(first).encode())
    plat.evidence.delete(first_key)                             # possible only without bucket retention
    plat.evidence.create(first_key, json.dumps(first).encode())
    assert verify_chain(plat) == {"supplier-prices-p1": False}


def test_erasure_removes_rows_snapshots_and_data_files(plat, source):
    _file(source)
    runner.run(SPEC, plat)
    p = Pipeline.load(SPEC)
    out = trusted.erase(plat, p.contract, TABLE, [("SUP001", "SKU000003", dt.date(2026, 11, 8))])
    rows = table_rows(plat, TABLE)
    assert len(rows) == 19 and "SKU000003" not in {r["sku"] for r in rows}
    assert out["snapshots_left"] == 1 and out["data_files_deleted"] >= 1


def test_catalogue_entry_and_dcat_export(plat, source):
    _file(source)
    runner.run(SPEC, plat)
    entry = json.loads(plat.catalogue.get(f"entries/{TABLE}.json"))
    assert entry["contract_id"] == "buying-supplier-prices" and entry["product_id"] == "supplier-costs"
    assert "contact_email" not in entry["classification"] and entry["region"] == "local"
    dcat = json.loads(plat.catalogue.get(f"dcat/{TABLE}.jsonld"))
    access = dcat["dcat:distribution"][0]["dcat:accessURL"]["@id"]
    assert dcat["@type"] == "dcat:Dataset" and access == entry["table_location"]


def test_run_in_region_not_approved_for_product_is_blocked(plat, source, monkeypatch):
    monkeypatch.setenv("GOVINGEST_REGION", "us-east-1")
    from govingest.platform import Platform
    _file(source)
    rec = runner.run(SPEC, Platform.from_env())
    assert rec["status"] == "failed" and rec["criterion_results"]["T7"] == "fail"
    assert chains(plat) == {}  # denied location cannot receive payload or durable evidence


def test_missing_start_event_blocks_t6(plat, source, monkeypatch):
    """Gap 3 test: T6 fails when START.json is absent before step 9."""
    from govingest.evidence import Recorder
    _file(source)
    original = Recorder.start

    def start_then_delete(self, run_id, pipeline_id, owner):
        key = original(self, run_id, pipeline_id, owner)
        self.plat.evidence.delete(f"openlineage/supplier-prices-p1/{run_id}/START.json")
        return key

    monkeypatch.setattr(Recorder, "start", start_then_delete)
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "failed" and rec["criterion_results"]["T6"] == "fail"
    assert rows_or_none(plat, TABLE) in (None, [])


def test_lineage_endpoint_down_does_not_stop_the_run(plat, source, monkeypatch):
    monkeypatch.setenv("OPENLINEAGE_URL", "http://127.0.0.1:1")          # nothing listens on port 1
    _file(source)
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published", rec.get("error")


def test_failed_run_keeps_its_evidence_when_the_cleanup_fails(plat, source, monkeypatch):
    suppliers.write_file(source, "SUP001", "2026-11-08", suppliers.rows("SUP001", "2026-11-08", 5), trailer=9)

    def catalogue_down(*_args):
        raise ConnectionError("catalogue down")

    monkeypatch.setattr(trusted, "discard", catalogue_down)
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "failed" and "T5 failed" in rec["error"]
    assert len(chains(plat)["supplier-prices-p1"]) == 1
    assert plat.evidence.exists(f"openlineage/supplier-prices-p1/{rec['run_id']}/FAIL.json")


def test_run_without_new_data_has_an_end_event(plat, source):
    _file(source)
    runner.run(SPEC, plat)
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "no_new_data"
    assert plat.evidence.exists(f"openlineage/supplier-prices-p1/{rec['run_id']}/COMPLETE.json")


def test_large_set_of_composite_keys(plat, source):
    """Many composite keys must not make a filter that is too deep for the Python stack."""
    _file(source, n=1200)
    assert runner.run(SPEC, plat)["status"] == "published"
    p = Pipeline.load(SPEC)
    keys = [tuple(r[k] for k in p.contract.keys) for r in table_rows(plat, TABLE)][:1100]
    trusted.erase(plat, p.contract, TABLE, keys)
    assert len(table_rows(plat, TABLE)) == 100


ERASED = ["SUP001", "SKU000003", "2026-11-08"]


def test_erasure_leaves_evidence_without_the_key(plat, source):
    _file(source)
    runner.run(SPEC, plat)
    rec = runner.erase(SPEC, ERASED, plat)
    assert rec["status"] == "erasure_pending_retention" and rec["rows_deleted"] == 1
    entries = chains(plat)["supplier-prices-p1"]
    assert entries[-1]["record"]["run_id"] == rec["run_id"] and all(verify_chain(plat).values())
    text = json.dumps(entries[-1]["record"])
    assert "SKU000003" not in text and rec["key_token"].startswith("tok_")
    until = dt.datetime.fromisoformat(rec["landing_retention_ends"])
    assert 29 <= (until - dt.datetime.now(dt.timezone.utc)).days <= 30


def test_erasure_of_a_key_that_is_absent_is_in_the_evidence(plat, source):
    _file(source)
    runner.run(SPEC, plat)
    assert runner.erase(SPEC, ["SUP001", "NOT-THERE", "2026-11-08"], plat)["rows_deleted"] == 0
    assert len(table_rows(plat, TABLE)) == 20


def test_erasure_removes_quarantined_copies(plat, source):
    _file(source)
    runner.run(SPEC, plat)
    bad = {"supplier_id": "SUP001", "sku": "SKU000003", "effective_date": "2026-11-08", "cost_price": "x"}
    quarantine.put_records(plat, "supplier-prices-p1", "r1", [(bad, ["type_error:cost_price:x"]),
                                                               ({**bad, "sku": "OTHER"}, ["type_error:cost_price:x"])])
    quarantine.put_key_hold(plat, "supplier-prices-p1", "r2", [(bad, ["key_hold"])])
    rec = runner.erase(SPEC, ERASED, plat)
    left = b"".join(plat.quarantine.get(k) for k in plat.quarantine.list())
    assert rec["quarantine_records_deleted"] == 2 and b"SKU000003" not in left and b"OTHER" in left


def test_failed_erasure_is_in_the_evidence(plat, source, monkeypatch):
    _file(source)
    runner.run(SPEC, plat)
    monkeypatch.setattr(trusted, "erase", lambda *a: (_ for _ in ()).throw(OSError("storage is down")))
    with pytest.raises(OSError):
        runner.erase(SPEC, ERASED, plat)
    last = chains(plat)["supplier-prices-p1"][-1]["record"]
    assert last["status"] == "erasure_failed" and last["error"] == "OSError"      # a message can hold the key


def test_erasure_waits_for_a_run_of_the_same_pipeline(plat, source):
    _file(source)
    runner.run(SPEC, plat)
    done = threading.Event()
    with PositionStore(plat.position_dsn).pipeline_lock("supplier-prices-p1"):
        t = threading.Thread(target=lambda: (runner.erase(SPEC, ERASED, plat), done.set()))
        t.start()
        assert not done.wait(2)
    t.join(30)
    assert done.is_set()


def test_erasure_refuses_a_key_with_the_wrong_number_of_parts(plat, source):
    _file(source)
    runner.run(SPEC, plat)
    with pytest.raises(runner.RunBlocked, match="supplier_id, sku, effective_date"):
        runner.erase(SPEC, ["SUP001"], plat)



def test_terminal_failure_leaves_candidate_uncommitted_and_restarts_same_run(plat, source, monkeypatch):
    from govingest.evidence import Recorder

    _file(source)
    with monkeypatch.context() as m:
        def fail(*args, **kwargs):
            raise ConnectionError("evidence unavailable")
        m.setattr(Recorder, "complete", fail)
        rec = runner.run(SPEC, plat)
    store = PositionStore(plat.position_dsn)
    assert rec["status"] == "published_post_step_error"
    assert store.committed_release("supplier-prices-p1") is None
    assert store.get("supplier-prices-p1") == (None, 0)
    recovered = runner.run(SPEC, plat)
    assert recovered["status"] == "published" and recovered["run_id"] == rec["run_id"]
    assert store.committed_release("supplier-prices-p1")["snapshot"] == recovered["main_snapshot_id"]


def test_erasure_revokes_release_and_suppresses_later_source_replay(plat, source):
    _file(source)
    assert runner.run(SPEC, plat)["status"] == "published"
    store = PositionStore(plat.position_dsn)
    before = store.committed_release("supplier-prices-p1")
    receipt = runner.erase(SPEC, ERASED, plat)
    assert receipt["status"] == "erasure_pending_retention"
    assert not store.is_release_committed("supplier-prices-p1", before["run_id"])
    _file(source, n=21)  # same subject in a changed source payload
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published" and rec["count_suppressed"] == 1
    assert "SKU000003" not in {r["sku"] for r in table_rows(plat, TABLE)}



def test_empty_checkpoint_recovers_without_replacing_data_release(plat, source, monkeypatch):
    from govingest.evidence import Recorder

    _file(source)
    first = runner.run(SPEC, plat)
    store = PositionStore(plat.position_dsn)
    before = store.get("supplier-prices-p1")
    with monkeypatch.context() as m:
        def fail(*args, **kwargs):
            raise ConnectionError("evidence unavailable")
        m.setattr(Recorder, "complete_without_data", fail)
        pending = runner.run(SPEC, plat)
    assert pending["status"] == "checkpoint_pending" and store.get("supplier-prices-p1") == before
    assert store.committed_release("supplier-prices-p1")["run_id"] == first["run_id"]
    recovered = runner.run(SPEC, plat)
    assert recovered["status"] == "no_new_data" and recovered["run_id"] == pending["run_id"]
    assert store.committed_release("supplier-prices-p1")["run_id"] == first["run_id"]
    assert store.pending_release("supplier-prices-p1") is None


def test_exact_unanchored_terminal_tail_recovers_after_lost_anchor_write(plat, source, monkeypatch):
    from govingest.evidence import verify_anchored_chain

    _file(source)
    with monkeypatch.context() as m:
        def fail(*args, **kwargs):
            raise ConnectionError("anchor write interrupted")
        m.setattr(PositionStore, "advance_evidence_head", fail)
        pending = runner.run(SPEC, plat)
    store = PositionStore(plat.position_dsn)
    assert pending["status"] == "published_post_step_error"
    assert store.committed_release("supplier-prices-p1") is None
    assert store.get("supplier-prices-p1") == (None, 0)
    recovered = runner.run(SPEC, plat)
    assert recovered["status"] == "published" and recovered["run_id"] == pending["run_id"]
    assert verify_anchored_chain(plat, store.evidence_heads()) == {"supplier-prices-p1": True}
    assert len(chains(plat)["supplier-prices-p1"]) == 1


def test_inconsistent_unanchored_tail_never_commits(plat, source, monkeypatch):
    _file(source)
    with monkeypatch.context() as m:
        def fail(*args, **kwargs):
            raise ConnectionError("anchor write interrupted")
        m.setattr(PositionStore, "advance_evidence_head", fail)
        pending = runner.run(SPEC, plat)
    key = plat.evidence.list("records/supplier-prices-p1/")[0]
    entry = json.loads(plat.evidence.get(key))
    entry["record"]["count_passed"] = 999
    plat.evidence.delete(key)
    plat.evidence.create(key, json.dumps(entry).encode())
    store = PositionStore(plat.position_dsn)
    result = runner.run(SPEC, plat)
    assert result["run_id"] == pending["run_id"] and result["status"] == "published_post_step_error"
    assert store.pending_release("supplier-prices-p1") is not None
    assert store.committed_release("supplier-prices-p1") is None and store.get("supplier-prices-p1") == (None, 0)


def test_pending_new_data_keeps_previous_committed_snapshot_visible(plat, source):
    _file(source)
    first = runner.run(SPEC, plat)
    _file(source, supplier="SUP002")
    with pytest.raises(runner.SimulatedCrash):
        runner.run(SPEC, plat, crash_after=10)
    assert len(table_rows(plat, TABLE)) == 40    # internal main has moved
    assert len(trusted.read_committed(plat, "supplier-prices-p1", TABLE)) == 20
    assert trusted.committed_snapshot(plat, "supplier-prices-p1", TABLE) == first["main_snapshot_id"]
    assert runner.run(SPEC, plat)["status"] == "published"
    assert len(trusted.read_committed(plat, "supplier-prices-p1", TABLE)) == 40
