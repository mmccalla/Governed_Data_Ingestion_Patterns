"""Targeted deterministic regressions for the trust hardening slices.

All payloads are synthetic. Mock policy responses test the client boundary,
not a claim of real-service correctness; corresponding Rego tests run in OPA.
"""
from copy import deepcopy
from types import SimpleNamespace

import pytest
from conftest import REPO

from govingest import cli, policy, protect
from govingest.contract import Contract
from govingest.spec import Pipeline

CRM = REPO / "products/crm/crm-accounts/accounts.odcs.yaml"
CRM_SPEC = CRM.with_name("accounts.pipeline.yaml")


@pytest.mark.parametrize("result", [None, {}, "", False, [None], [1]])
def test_g7_rejects_missing_or_malformed_decision(monkeypatch, result):
    monkeypatch.setattr(policy, "evaluate", lambda *_: result)
    assert cli.cmd_policy(SimpleNamespace()) != 0


def test_g7_valid_empty_deny_is_success(monkeypatch):
    monkeypatch.setattr(policy, "evaluate", lambda *_: [])
    assert cli.cmd_policy(SimpleNamespace()) == 0


def test_runtime_output_port_rejects_ambiguous_name():
    p = Pipeline.load(CRM_SPEC)
    second = deepcopy(p.product["outputPorts"][0])
    second["version"] = "2.1.1"
    p.product["outputPorts"].append(second)
    with pytest.raises(ValueError, match="exactly one"):
        p.output_port()


def test_protection_decision_missing_field_is_denied(monkeypatch):
    c = Contract.load(CRM)
    monkeypatch.setattr(policy, "decide", lambda *_: ({"email": "tokenise"}, None))
    with pytest.raises(ValueError, match="protection"):
        protect.decide(c, "local")


def test_protection_apply_missing_or_unknown_action_denied():
    for actions in ({}, {"email": "bogus"}):
        with pytest.raises(ValueError, match="protection"):
            protect.apply([{"email": "synthetic@example.invalid"}], actions, b"synthetic")


@pytest.mark.parametrize("result", [
    None, {}, {"allow": True, "criteria": {}, "deny": []},
    {"allow": "true", "criteria": {f"T{i}": "pass" for i in range(1, 9)}, "deny": []},
    {"allow": True, "criteria": {f"T{i}": "pass" for i in range(1, 8)}, "deny": []},
    {"allow": True, "criteria": {**{f"T{i}": "pass" for i in range(1, 9)}, "T5": "fail"}, "deny": []},
    {"allow": True, "criteria": {f"T{i}": "pass" for i in range(1, 9)}, "deny": ["denied"]},
])
def test_publish_requires_complete_consistent_result(result):
    with pytest.raises(ValueError):
        policy.require_publish_decision(result)


def test_publish_accepts_only_explicit_valid_allow():
    good = {"allow": True, "criteria": {f"T{i}": "pass" for i in range(1, 9)}, "deny": []}
    assert policy.require_publish_decision(good) == good
    denied = {"allow": False, "criteria": {**good["criteria"], "T5": "fail"}, "deny": ["T5 failed"]}
    assert policy.require_publish_decision(denied) == denied


@pytest.mark.parametrize("region", ["", "us-east-1", "europe-west2"])
def test_unapproved_or_unverified_cloud_location_stops_before_database_or_acquisition(monkeypatch, tmp_path, region):
    from govingest import runner
    from govingest.platform import Platform

    plat = Platform(f"file://{tmp_path}/store", "postgresql://unused/db", tmp_path, region=region)
    called = []

    def fail_store(*_args, **_kwargs):
        called.append("database")
        raise AssertionError("database must not be accessed without residency admission")

    monkeypatch.setattr(runner, "PositionStore", fail_store)
    rec = runner.run(str(CRM_SPEC), plat)
    assert rec["status"] == "failed"
    assert rec["criterion_results"]["T7"] == "fail"
    assert called == []
    assert not (tmp_path / "store").exists()


def test_spoofing_local_region_with_cloud_storage_does_not_acquire(monkeypatch, tmp_path):
    from govingest import runner
    from govingest.platform import Platform

    plat = Platform("gs://not-a-real-bucket", "postgresql://unused/db", tmp_path, region="local")
    monkeypatch.setattr(runner, "PositionStore", lambda *_: pytest.fail("database accessed"))
    assert runner.run(str(CRM_SPEC), plat)["criterion_results"]["T7"] == "fail"


def test_signed_location_witness_is_scoped_and_expires(tmp_path, monkeypatch):
    import base64
    import datetime as dt
    import json

    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

    from govingest import residency
    from govingest.platform import Platform

    plat = Platform("gs://synthetic-test", "postgresql://unused/db", tmp_path,
                    region="europe-west2", opa_url="http://opa.govingest:8181")
    monkeypatch.setenv("CRM_BASE_URL", "https://synthetic.example.invalid")
    monkeypatch.setenv("PYICEBERG_CATALOG__GOVINGEST__URI", "http://lakekeeper.govingest:8181/catalog")
    monkeypatch.setenv("PYICEBERG_CATALOG__GOVINGEST__WAREHOUSE", "govingest")
    monkeypatch.setenv("GOVINGEST_WORKLOAD_IDENTITY", "synthetic-workload")
    p = Pipeline.load(CRM_SPEC)
    key = Ed25519PrivateKey.generate()
    (tmp_path / "public.pem").write_bytes(key.public_key().public_bytes(
        Encoding.PEM, PublicFormat.SubjectPublicKeyInfo))
    now = dt.datetime(2026, 12, 29, 10, tzinfo=dt.timezone.utc)
    claims = {
        "pipeline_id": p.id, "region": plat.region,
        "binding": residency.binding(p, plat),
        "issued_at": int(now.timestamp()) - 30, "expires_at": int(now.timestamp()) + 30,
        "resources": {r: {"id": f"synthetic/{r}", "region": plat.region} for r in residency.REQUIRED_RESOURCES},
    }
    witness_file = tmp_path / f"{p.id}.json"

    def sign(c):
        witness_file.write_text(json.dumps({"claims": c, "signature":
            base64.b64encode(key.sign(residency._json_bytes(c))).decode()}))

    sign(claims)
    assert residency.require(p, plat, root=tmp_path, now=now)["kind"] == "signed-deployment-witness"
    with pytest.raises(residency.ResidencyDenied):
        residency.require(p, plat, root=tmp_path, now=now + dt.timedelta(seconds=31))
    with pytest.raises(residency.ResidencyDenied):
        residency.require(p, Platform("gs://changed-bucket", plat.position_dsn, tmp_path,
                                       region=plat.region, opa_url=plat.opa_url), root=tmp_path, now=now)
    bad = deepcopy(claims)
    bad["resources"]["warehouse"]["region"] = "us-east-1"
    sign(bad)
    with pytest.raises(residency.ResidencyDenied):
        residency.require(p, plat, root=tmp_path, now=now)
    bad["resources"].pop("backups")
    sign(bad)
    with pytest.raises(residency.ResidencyDenied):
        residency.require(p, plat, root=tmp_path, now=now)
    # Unsigned change to originally signed claims is rejected.
    sign(claims)
    raw = json.loads(witness_file.read_text())
    raw["claims"]["resources"]["warehouse"]["id"] = "other-resource"
    witness_file.write_text(json.dumps(raw))
    with pytest.raises(residency.ResidencyDenied):
        residency.require(p, plat, root=tmp_path, now=now)


def test_receiver_location_guard_refuses_request_before_kafka_append():
    from threading import Thread
    from unittest.mock import MagicMock

    import requests

    from govingest.adapters.event_receiver import serve
    from govingest.residency import ResidencyDenied

    sink = MagicMock()

    def denied():
        raise ResidencyDenied("T7")

    server = serve(sink, ["synthetic"], 300, 0, admit=denied)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        address = f"http://127.0.0.1:{server.server_address[1]}"
        session = requests.Session()
        session.trust_env = False
        assert session.get(address + "/healthz", timeout=3).status_code == 503       # no traffic
        assert session.get(address + "/livez", timeout=3).status_code == 200         # no restart
        assert session.post(address + "/hooks/payments", data=b"synthetic", timeout=3).status_code == 503
        sink.append.assert_not_called()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


def test_receiver_restart_does_not_depend_on_the_location_file():
    from govingest.assemble import receiver_manifests
    from govingest.spec import Pipeline

    spec = "products/payments/payment-status/payment_events.pipeline.yaml"
    deployment = next(m for m in receiver_manifests(Pipeline.load(spec), spec) if m["kind"] == "Deployment")
    container = deployment["spec"]["template"]["spec"]["containers"][0]
    assert container["livenessProbe"]["httpGet"]["path"] == "/livez"
    assert container["readinessProbe"]["httpGet"]["path"] == "/healthz"


def test_generated_connector_job_checks_admission_before_registration():
    from govingest.assemble import register_job

    job = register_job({"synthetic": '{"config":{}}'})
    spec = job["spec"]["template"]["spec"]
    assert "preflight" in spec["initContainers"][0]["command"][2]
    assert any(v["name"] == "residency" for v in spec["volumes"])


def test_t5_requires_exact_candidate_state():
    import pyarrow as pa

    from govingest.reconcile import check

    expected = pa.table({"id": [1, 2], "value": ["a", "b"]})
    for audit in (
        expected.slice(0, 0),
        pa.table({"id": [1, 3], "value": ["a", "b"]}),
        pa.table({"id": [1, 2], "value": ["a", "wrong"]}),
        pa.table({"id": pa.array([1, 2], type=pa.int32()), "value": ["a", "b"]}),
    ):
        assert not check(2, 0, 2, 2, 0, audit, ["id"], expected_state=expected)["success"]
    assert check(2, 0, 2, 2, 0, expected.take([1, 0]), ["id"], expected_state=expected)["success"]
    assert not check(2, 0, 2, 2, 0, expected, ["id"])["success"]


def test_ordered_upsert_does_not_replace_newer_with_last_arrival():
    from govingest.trusted import net_state

    newest = {"id": 1, "revision": 10}
    older = {"id": 1, "revision": 9}
    rows, deletes, _ = net_state([newest, older], [], ["id"], "revision")
    assert rows == [newest]
    assert not deletes


def test_adapter_metadata_is_preserved_only_when_explicitly_allowed():
    from govingest.validate import validate

    c = Contract.load(CRM)
    rec = {"_seq": [1, 2, 3], "_not_adapter_metadata": "synthetic"}
    assert validate([rec], c, metadata_fields={"_seq"}).payload_errors
    c.doc["schema"][0]["properties"] = []
    c.doc["schema"][0]["quality"] = []
    assert validate([{"_seq": [1, 2, 3]}], c, metadata_fields={"_seq"}).passed == [
        {"_seq": [1, 2, 3]}]
    assert validate([{"_seq": [1, 2, 3]}], c).payload_errors


def test_odcs_integer_maps_to_iceberg_integer():
    import pyarrow as pa

    c = Contract.load(REPO / "products/oms/store-orders/orders.odcs.yaml")
    assert c.arrow_schema().field("store_id").type == pa.int32()
    assert c.arrow_schema().field("order_id").type == pa.int64()


def test_local_mode_rejects_remote_warehouse_and_position(monkeypatch, tmp_path):
    from govingest import residency
    from govingest.platform import Platform

    p = Pipeline.load(CRM_SPEC)
    plat = Platform(f"file://{tmp_path}/store", "postgresql://127.0.0.1/db", tmp_path, region="local")
    monkeypatch.setenv("PYICEBERG_CATALOG__GOVINGEST__WAREHOUSE", "gs://remote-warehouse")
    with pytest.raises(residency.ResidencyDenied):
        residency.require(p, plat)
    monkeypatch.delenv("PYICEBERG_CATALOG__GOVINGEST__WAREHOUSE")
    with pytest.raises(residency.ResidencyDenied):
        residency.require(p, Platform(plat.store_url, "postgresql://remote.example.invalid/db",
                                       tmp_path, region="local"))


def test_preflight_executes_all_pipeline_admissions(monkeypatch, tmp_path):
    monkeypatch.setenv("GOVINGEST_STORE_URL", f"file://{tmp_path}/store")
    monkeypatch.setenv("GOVINGEST_REGION", "local")
    monkeypatch.setenv("GOVINGEST_POSITION_DSN", "postgresql://127.0.0.1/db")
    assert cli.cmd_preflight(SimpleNamespace()) == 0
