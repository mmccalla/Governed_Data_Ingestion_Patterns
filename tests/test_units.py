import io
import json
import uuid

import pytest
from conftest import REPO

from govingest import compat, protect, verify
from govingest.contract import Contract
from govingest.position import PositionConflict, PositionStore
from govingest.validate import validate
from govingest.platform import uuid7

CRM = REPO / "products/crm/crm-accounts/accounts.odcs.yaml"


def test_uuid7_is_a_version_7_uuid():
    assert uuid.UUID(uuid7()).version == 7


def test_position_store_rejects_stale_write(plat):
    s = PositionStore(plat.position_dsn)
    s.compare_and_set("p", 0, "a")
    s.compare_and_set("p", 1, "b")
    with pytest.raises(PositionConflict):
        s.compare_and_set("p", 1, "c")


def test_compat_blocks_breaking_change_without_major(tmp_path):
    old = Contract.load(CRM)
    doc = dict(old.doc)
    doc["schema"] = [dict(old.doc["schema"][0], properties=[p for p in old.doc["schema"][0]["properties"] if p["name"] != "status"])]
    new = Contract(dict(doc, version="2.2.0"), CRM)
    assert compat.check(old, new) == ["breaking change without new major version (2.1.0 to 2.2.0): field removed: status"]
    assert compat.check(old, Contract(dict(doc, version="3.0.0"), CRM)) == []


def test_validate_types_and_required():
    c = Contract.load(CRM)
    good = {"account_id": "A1", "full_name": "N", "email": "a@b.co", "marketing_consent": "true", "status": "active",
            "updated_at": "2026-11-07T09:00:00Z"}
    res = validate([good, {**good, "account_id": None}, {**good, "marketing_consent": "maybe"}], c)
    assert len(res.passed) == 1
    assert [r for _, r in res.failed] == [["required:account_id"], ["type_error:marketing_consent:not boolean: maybe"]]


def test_protect_actions_from_policy_and_apply():
    c = Contract.load(CRM)
    actions = protect.decide(c, "local")
    assert actions["email"] == "tokenise" and actions["full_name"] == "keep" and actions["account_id"] == "keep"
    out = protect.apply([{"email": "a@b.co", "full_name": "N"}], actions, b"k")
    assert out[0]["email"].startswith("tok_") and out[0]["full_name"] == "N"


def test_position_store_concurrent_ddl(pg_server):
    """Concurrent DDL must not raise UniqueViolation on pg_type_typname_nsp_index."""
    import multiprocessing
    import psycopg
    from conftest import new_database

    for _attempt in range(20):
        dsn = new_database(pg_server)
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("drop table if exists govingest_position cascade")
            c.execute("drop table if exists govingest_held_key cascade")

        barrier = multiprocessing.Barrier(8)
        errors = multiprocessing.Manager().list()

        def worker(dsn: str, barrier: multiprocessing.Barrier, errors: list) -> None:
            barrier.wait()
            try:
                PositionStore(dsn)
            except Exception as e:
                errors.append(str(e))

        processes = [
            multiprocessing.Process(target=worker, args=(dsn, barrier, errors))
            for _ in range(8)
        ]
        for p in processes:
            p.start()
        for p in processes:
            p.join(timeout=30)

        assert not errors, f"Concurrent DDL raised errors: {list(errors)}"

        with psycopg.connect(dsn, autocommit=True) as c:
            pos = c.execute("select count(*) from govingest_position").fetchone()
            held = c.execute("select count(*) from govingest_held_key").fetchone()
            assert pos is not None and held is not None


def test_verify_opa_decisions_pass():
    """Unit test for verify_opa_decisions: matching decisions pass."""
    from unittest.mock import MagicMock
    plat = MagicMock()
    decision_id = "12345678-1234-1234-1234-123456789012"
    record = {
        "pipeline_id": "test-pipeline",
        "status": "published",
        "policy_decision_id": decision_id,
        "criterion_results": {"T1": "pass", "T2": "pass"},
    }
    plat_mock = MagicMock()

    class FakeEvidence:
        def list(self, prefix):
            return ["records/test-pipeline/0000000000.json"]
        def get(self, key):
            return json.dumps({
                "sequence": 0, "prev_hash": "0" * 64, "record_hash": "abc",
                "record": record
            }).encode()

    plat_mock.evidence = FakeEvidence()
    opa_log = json.dumps({
        "decision_id": decision_id,
        "path": "ingest/publish/decision",
        "input": {"pipeline": {"pipeline_id": "test-pipeline"}},
        "result": {"allow": True, "criteria": {"T1": "pass", "T2": "pass"}}
    })
    success, errors = verify.verify_opa_decisions(io.StringIO(opa_log), plat_mock, require_server_decisions=True)
    assert success, errors


def test_verify_opa_decisions_non_uuid_fallback():
    """Unit test for verify_opa_decisions: non-UUID fallback fails in strict mode."""
    from unittest.mock import MagicMock
    plat_mock = MagicMock()
    record = {
        "pipeline_id": "test-pipeline",
        "status": "published",
        "policy_decision_id": "not-a-valid-uuid-string",
        "criterion_results": {"T1": "pass"},
    }

    class FakeEvidence:
        def list(self, prefix):
            return ["records/test-pipeline/0000000000.json"]
        def get(self, key):
            return json.dumps({
                "sequence": 0, "prev_hash": "0" * 64, "record_hash": "abc",
                "record": record
            }).encode()

    plat_mock.evidence = FakeEvidence()
    success, errors = verify.verify_opa_decisions(io.StringIO(""), plat_mock, require_server_decisions=True)
    assert not success
    assert any("is not a UUID" in e for e in errors)


def test_verify_opa_decisions_tampered_log():
    """Unit test for verify_opa_decisions: duplicate decision_id with different results fails."""
    from unittest.mock import MagicMock
    plat_mock = MagicMock()

    class FakeEvidence:
        def list(self, prefix):
            return []
        def get(self, key):
            return b"{}"

    plat_mock.evidence = FakeEvidence()
    decision_id = "12345678-1234-1234-1234-123456789012"
    log1 = json.dumps({
        "decision_id": decision_id, "path": "ingest/publish/decision",
        "result": {"allow": True, "criteria": {"T1": "pass"}}
    })
    log2 = json.dumps({
        "decision_id": decision_id, "path": "ingest/publish/decision",
        "result": {"allow": False, "criteria": {"T1": "fail"}}
    })
    success, errors = verify.verify_opa_decisions(io.StringIO(log1 + "\n" + log2), plat_mock, require_server_decisions=False)
    assert not success
    assert any("duplicate decision_id" in e for e in errors)


def test_verify_parse_expected():
    """Unit test for _parse_expected helper."""
    assert verify._parse_expected(None) == {}
    assert verify._parse_expected("") == {}
    assert verify._parse_expected("a=1,b=2") == {"a": 1, "b": 2}
    assert verify._parse_expected("pipeline-p1=430") == {"pipeline-p1": 430}
