import uuid

import pytest
from conftest import REPO

from govingest import compat, protect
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
