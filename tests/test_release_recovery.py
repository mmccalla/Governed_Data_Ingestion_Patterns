"""Regression probes exercise public operations with real Postgres, OPA and Iceberg."""

import json
import shutil
import uuid
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from test_common import ERASED, SPEC, TABLE, _file, source  # noqa: F401
from test_locations import cloud  # noqa: F401

from govingest import cli, policy, residency, runner, trusted, verify
from govingest.contract import Contract
from govingest.evidence import Recorder, chains
from govingest.platform import Store
from govingest.position import PositionStore
from govingest.spec import Pipeline

P = "supplier-prices-p1"


def down(*args, **kwargs):
    raise ConnectionError("unavailable")


def read(plat):
    return trusted.read_committed(plat, P, TABLE).to_pylist()


def test_unknown(plat):
    assert cli.main(["verify-data", "--pipelines", "missing"]) == 1


def test_verified_pointer(plat, source, monkeypatch):  # noqa: F811
    _file(source)
    runner.run(SPEC, plat)
    _file(source, supplier="SUP002")
    with monkeypatch.context() as m:
        m.setattr(Recorder, "complete", down)
        assert runner.run(SPEC, plat)["status"] == "published_post_step_error"
    assert verify.verify_data(plat, [P], expected_rows={P: 20})[0].success


def test_show_receipt(plat, source, monkeypatch, capsys):  # noqa: F811
    _file(source)
    first = runner.run(SPEC, plat)
    _file(source, supplier="SUP002")
    with monkeypatch.context() as m:
        m.setattr(Recorder, "complete", down)
        assert runner.run(SPEC, plat)["status"] == "published_post_step_error"
    monkeypatch.setenv("GOVINGEST_WORKLOAD_IDENTITY", "new")
    monkeypatch.setattr(runner.protect, "decide", down)
    assert runner.run(SPEC, plat)["status"] == "failed"
    capsys.readouterr()
    assert cli.main(["show-run", P]) == 0
    assert json.loads(capsys.readouterr().out)["catalogue_entry"]["last_run_id"] == first["run_id"]


def test_cross_pipeline(plat, source, monkeypatch):  # noqa: F811
    _file(source)
    runner.run(SPEC, plat)
    original = Store.list

    def listing(self, prefix):
        return list(original(self, prefix)) + (["records/other/0000000000.json"] if prefix == "records/" else [])

    monkeypatch.setattr(Store, "list", listing)
    assert len(read(plat)) == 20


@pytest.mark.parametrize("method", ["prepare_release", "compare_and_set_with_holds"])
def test_lost_reply(plat, source, monkeypatch, method):  # noqa: F811
    _file(source)
    original = getattr(PositionStore, method)

    def lost(*args, **kwargs):
        original(*args, **kwargs)
        raise ConnectionError("lost acknowledgement")

    with monkeypatch.context() as m:
        m.setattr(PositionStore, method, lost)
        result = runner.run(SPEC, plat)
    if method == "compare_and_set_with_holds":
        assert result["status"] == "published"
    runner.run(SPEC, plat)
    assert runner.run(SPEC, plat)["status"] == "no_new_data"
    assert len(read(plat)) == 20


@pytest.mark.parametrize("other", [True, False])
def test_erasure_fence(plat, source, monkeypatch, other):  # noqa: F811
    _file(source)
    runner.run(SPEC, plat)
    with monkeypatch.context() as m:
        m.setattr(trusted, "erase", down)
        with pytest.raises(ConnectionError):
            runner.erase(SPEC, ERASED, plat)
    if other:
        with pytest.raises(runner.RunBlocked):
            runner.erase(SPEC, ["SUP001", "SKU000004", ERASED[2]], plat)
    else:
        _file(source, supplier="SUP002")
        assert runner.run(SPEC, plat)["status"] == "failed"
    with pytest.raises(ValueError):
        read(plat)
    assert runner.erase(SPEC, ERASED, plat)["release_restored"]
    runner.run(SPEC, plat)
    rows = read(plat)
    assert len(rows) == (19 if other else 39)
    assert not any(row["sku"] == ERASED[1] and "SUP001" in row.values() for row in rows)


def test_restore_gap(plat, source, monkeypatch):  # noqa: F811
    _file(source)
    runner.run(SPEC, plat)
    with monkeypatch.context() as m:
        m.setattr(runner, "_restore_release", down)
        with pytest.raises(ConnectionError):
            runner.erase(SPEC, ERASED, plat)
    runner.run(SPEC, plat)
    assert runner.run(SPEC, plat)["status"] == "no_new_data"
    assert len(read(plat)) == 19


def test_orphan_file(plat, source, monkeypatch):  # noqa: F811
    _file(source)
    runner.run(SPEC, plat)
    table = trusted.catalog(plat).load_table(trusted.ident(TABLE))
    lost = []

    def fail(self, path):
        lost.append(Path(urlsplit(path).path))
        raise ConnectionError()

    with monkeypatch.context() as m:
        m.setattr(type(table.io), "delete", fail)
        with pytest.raises(ConnectionError):
            runner.erase(SPEC, ERASED, plat)
    assert lost[0].exists()
    assert runner.erase(SPEC, ERASED, plat)["release_restored"]
    assert not lost[0].exists()


def test_orphan_branch(plat, source):  # noqa: F811
    _file(source)
    runner.run(SPEC, plat)
    _file(source, n=21)
    with pytest.raises(runner.SimulatedCrash):
        runner.run(SPEC, plat, crash_after=7)
    receipt = runner.erase(SPEC, ERASED, plat)
    assert receipt["release_restored"] and receipt["snapshots_left"] == 1
    assert len(read(plat)) == 19


@pytest.mark.parametrize("written", [True, False])
def test_failed_outbox(plat, source, monkeypatch, written):  # noqa: F811
    _file(source)
    original = Store.create

    def fail(self, key, data):
        if key.startswith("records/"):
            if written:
                original(self, key, data)
            raise ConnectionError()
        return original(self, key, data)

    with monkeypatch.context() as m:
        m.setattr(Store, "create", fail)
        m.setattr(runner.protect, "decide", down)
        with pytest.raises(ConnectionError):
            runner.run(SPEC, plat)
    assert runner.run(SPEC, plat)["status"] == "published"
    assert [e["record"]["status"] for e in chains(plat)[P]] == ["failed", "published"]


@pytest.mark.parametrize("mode", ["policy", "contract", "settings"])
def test_final_drift(plat, source, monkeypatch, mode):  # noqa: F811
    _file(source)
    original = Recorder.record_once

    def drift(*args, **kwargs):
        result = original(*args, **kwargs)
        if mode == "policy":
            monkeypatch.setattr(residency, "bundle_digest", lambda: "changed")
        if mode == "contract":
            monkeypatch.setattr(Contract, "sha256", lambda self: "changed")
        if mode == "settings":
            monkeypatch.setenv("GOVINGEST_WORKLOAD_IDENTITY", "changed")
        return result

    monkeypatch.setattr(Recorder, "record_once", drift)
    assert runner.run(SPEC, plat)["status"] != "published"
    assert PositionStore(plat.position_dsn).get(P) == (None, 0)


def test_opa_deny(plat, source, monkeypatch, tmp_path):  # noqa: F811
    _file(source)
    runner.run(SPEC, plat)
    copy = tmp_path / "policies"
    shutil.copytree(policy.REPO_ROOT / "policies", copy)
    (copy / "ingest" / "block.rego").write_text(
        'package ingest.publish\nimport rego.v1\ndeny contains "revoked" if { true }\n'
    )
    monkeypatch.setattr(policy, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(policy, "POLICY_DIRS", [copy / "ingest", copy / "data"])
    assert not runner.erase(SPEC, ERASED, plat)["release_restored"]
    with pytest.raises(ValueError):
        read(plat)


def test_changed_contract(plat, source, monkeypatch, tmp_path):  # noqa: F811
    path = Path(SPEC)
    copy = tmp_path / "spec"
    shutil.copytree(path.parent, copy)
    spec = str(copy / path.name)
    _file(source)
    runner.run(spec, plat)
    with monkeypatch.context() as m:
        m.setattr(Recorder, "complete", down)
        assert not runner.erase(spec, ERASED, plat)["release_restored"]
    p = Pipeline.load(spec)
    contract = copy / p.spec["contract"]["path"]
    version = p.contract.version
    contract.write_text(contract.read_text().replace(version, version.rsplit(".", 1)[0] + ".99"))
    assert Pipeline.load(spec).contract.version != version
    _file(source, supplier="SUP002")
    assert runner.run(spec, plat)["status"] == "published"
    assert len(read(plat)) == 39


@pytest.mark.parametrize("which", ["opa", "catalog", "age", "crm"])
def test_location(cloud, which, monkeypatch):  # noqa: F811
    p, plat, write = cloud
    write()
    if which == "age":
        f = residency.RECORD
        data = json.loads(f.read_text())
        data["checked_at"] = "1970-01-01T00:00:00Z"
        f.write_text(json.dumps(data))
        assert residency.require(p, plat)["checked_at"] == data["checked_at"]
        return
    if which == "opa":
        plat.opa_url = "https://elsewhere.invalid"
    if which == "catalog":
        monkeypatch.setenv("PYICEBERG_CATALOG__GOVINGEST__URI", "https://elsewhere.invalid")
    if which == "crm":
        p.spec["source"]["endpoint"] = "https://elsewhere.invalid"
    with pytest.raises(residency.ResidencyDenied):
        residency.require(p, plat)


def test_topic_prefix(plat):
    p = Pipeline.load("products/payments/payment-status/payment_events.pipeline.yaml")
    before = residency.binding(p, plat)
    plat.topic_prefix = uuid.uuid4().hex
    assert residency.binding(p, plat) != before


def test_live_policy_revocation_on_retry(plat, source, monkeypatch):  # noqa: F811
    _file(source)
    with monkeypatch.context() as m:
        m.setattr(Recorder, "complete", down)
        assert runner.run(SPEC, plat)["status"] == "published_post_step_error"
    original = policy.decide

    def deny(query, facts, endpoint):
        decision, decision_id = original(query, facts, endpoint)
        if query == "data.ingest.publish.decision":
            decision.update(allow=False, deny=["revoked"])
        return decision, decision_id

    monkeypatch.setattr(policy, "decide", deny)
    assert runner.run(SPEC, plat)["status"] != "published"
    with pytest.raises(ValueError):
        read(plat)


def test_erasures_link_current_snapshot_to_authorisation(plat, source):  # noqa: F811
    _file(source)
    runner.run(SPEC, plat)
    receipt = runner.erase(SPEC, ERASED, plat)
    release = PositionStore(plat.position_dsn).committed_release(P)
    assert release["policy_facts"]["erasure"]["snapshot"] == str(receipt["current_snapshot"])
    assert release["policy_facts"]["erasure"]["remaining"] == 19
    assert release["record"]["restore_input_sha256"] == policy.input_digest(release["policy_facts"])


def test_failed_restore_cli_exit(monkeypatch):
    monkeypatch.setattr(runner, "erase", lambda *_: {"release_restored": False})
    assert cli.main(["erase", str(SPEC), json.dumps(ERASED)]) == 1


def test_consumer_requires_location_before_ledger(plat, monkeypatch):
    plat.region = "eu-west-1"
    with pytest.raises(residency.ResidencyDenied):
        trusted.committed_receipt(plat, P, TABLE)
