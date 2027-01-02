"""Change only a disposable OPA server, keeping the packaged bundle unchanged."""
import json
import shutil
import socket
import subprocess
import time

import pytest
import requests
from test_common import ERASED, SPEC, _file, source  # noqa: F401
from test_release_recovery import P, down, read

from govingest import policy, protect, residency, runner, verify
from govingest.evidence import Recorder
from govingest.position import PositionStore
from govingest.spec import Pipeline


@pytest.fixture
def server(plat, tmp_path):
    bundle = tmp_path / "policies"
    shutil.copytree(policy.REPO_ROOT / "policies", bundle)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        addr = f"127.0.0.1:{sock.getsockname()[1]}"
    plat.opa_url = "http://" + addr
    url = plat.opa_url + "/v1/policies"
    logs = tmp_path / "opa.log"
    with logs.open("w") as output:
        proc = subprocess.Popen([policy.opa_bin(), "run", "-s", "--addr", addr,
                                 "--set", "decision_logs.console=true", "ingest", "data"],
                                cwd=bundle, stdout=output, stderr=subprocess.STDOUT)
        try:
            for _ in range(100):
                try:
                    modules = requests.get(url, timeout=2).json()["result"]
                    break
                except requests.ConnectionError:
                    time.sleep(.05)
            else:
                pytest.fail(logs.read_text()[-800:])

            def change(name, transform):
                module, = [m for m in modules if m["id"].endswith(name + ".rego")]
                response = requests.put(url + "/" + module["id"], data=transform(module["raw"]), timeout=3)
                response.raise_for_status()
            yield change, logs
        finally:
            proc.terminate()
            proc.wait(timeout=10)


@pytest.mark.parametrize("carry", [False, True])
def test_pending_protection(plat, source, server, monkeypatch, carry):  # noqa: F811
    change, _ = server
    digest = policy.bundle_digest()
    _file(source)
    if carry:
        assert runner.run(SPEC, plat)["status"] == "published"
    with monkeypatch.context() as m:
        m.setattr(Recorder, "complete", down)
        if carry:
            assert not runner.erase(SPEC, ERASED, plat)["release_restored"]
        else:
            assert runner.run(SPEC, plat)["status"] == "published_post_step_error"
    change("protect", lambda s: s.replace("f.name] := default_action(f)", 'f.name] := "remove"'))
    assert protect.decide(Pipeline.load(SPEC).contract, plat.region, plat.opa_url)["supplier_id"] == "remove"
    assert digest == policy.bundle_digest()
    assert runner.run(SPEC, plat)["status"] != "published"
    with pytest.raises(ValueError):
        read(plat)
    change("protect", str)
    assert runner.run(SPEC, plat)["status"] == "published"
    assert len(read(plat)) == (19 if carry else 20)


def test_commit_revocation(plat, source, server, monkeypatch):  # noqa: F811
    change, _ = server
    _file(source)
    digest = policy.bundle_digest()
    original = Recorder.record_once
    revoked = []

    def revoke(self, rec):
        result = original(self, rec)
        if rec["status"] == "published":
            change("publish", lambda s: s + '\ndeny contains "live policy revoked during commit"\n')
            facts = PositionStore(plat.position_dsn).pending_release(P)["policy_facts"]
            revoked.append(policy.decide("data.ingest.publish.decision", facts, plat.opa_url)[0]["allow"])
        return result

    with monkeypatch.context() as m:
        m.setattr(Recorder, "record_once", revoke)
        result = runner.run(SPEC, plat)
    assert revoked == [False] and digest == policy.bundle_digest()
    assert result["status"] != "published"
    assert PositionStore(plat.position_dsn).committed_release(P) is None
    with pytest.raises(ValueError):
        read(plat)
    change("publish", str)
    assert runner.run(SPEC, plat)["status"] == "published"
    assert len(read(plat)) == 20


def test_restore_outage(plat, source, monkeypatch):  # noqa: F811
    _file(source)
    runner.run(SPEC, plat)
    with monkeypatch.context() as m:
        m.setattr(Recorder, "complete", down)
        assert not runner.erase(SPEC, ERASED, plat)["release_restored"]
    with monkeypatch.context() as m:
        m.setattr(residency, "bundle_digest", lambda: "changed")
        m.setattr(protect, "decide", down)
        assert runner.run(SPEC, plat)["status"] == "failed"
        with pytest.raises(ValueError):
            read(plat)
    assert runner.run(SPEC, plat)["status"] == "published"
    assert len(read(plat)) == 19


def test_final_and_restore_log_proof(plat, source, server):  # noqa: F811
    _, logs = server
    _file(source)
    assert runner.run(SPEC, plat)["status"] == "published"
    assert runner.erase(SPEC, ERASED, plat)["release_restored"]
    release = PositionStore(plat.position_dsn).committed_release(P)
    ids = [release["record"]["restore_decision_id"]]
    ids.extend(item["decision_id"] for item in release["authorization"].values())
    lines = logs.read_text().splitlines()
    assert verify.verify_opa_decisions(lines, plat, require_server_decisions=True)[0]
    for decision_id in ids:
        reduced = [line for line in lines if decision_id not in line]
        assert not verify.verify_opa_decisions(reduced, plat, require_server_decisions=True)[0]
        forged = [json.dumps(dict(json.loads(line), result={})) if decision_id in line else line for line in lines]
        assert not verify.verify_opa_decisions(forged, plat, require_server_decisions=True)[0]
