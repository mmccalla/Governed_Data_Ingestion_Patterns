"""verify_data must not show a quality rule as passed when it did not run it."""
import pytest
from conftest import spec

from govingest import runner, verify
from govingest.contract import Contract
from sim import suppliers

PIPELINE = "supplier-prices-p1"


@pytest.fixture()
def published(plat, monkeypatch):
    root = plat.tmp / "drop"
    monkeypatch.setenv("SUPPLIER_SFTP_URL", f"file://{root}")
    suppliers.write_file(root, "SUP001", "2026-11-08", suppliers.rows("SUP001", "2026-11-08", 20))
    assert runner.run(spec("buying/supplier-costs/supplier_prices.pipeline.yaml"), plat)["status"] == "published"
    return plat


def _with_rule(monkeypatch, field, rule):
    load = Contract.load.__func__

    def changed(cls, path):
        contract = load(cls, path)
        if contract.id == "buying-supplier-prices":
            properties = contract.object["properties"]
            target = next(p for p in properties if p["name"] == field) if field else contract.object
            target.setdefault("quality", []).append(rule)
        return contract
    monkeypatch.setattr(Contract, "load", classmethod(changed))


def _result(plat):
    return verify.verify_data(plat, [PIPELINE])[0]


def test_good_data_passes(published):
    assert _result(published).errors == []


@pytest.mark.parametrize("field, rule", [
    (None, {"type": "sql", "name": "few_rows", "query": "select count(*) from supplier_prices", "mustBeLessThan": 5}),
    ("sku", {"metric": "invalidValues", "arguments": {"pattern": "NOT-A-SKU"}, "mustBe": 0}),
    ("sku", {"type": "custom", "engine": "soda", "implementation": "x"}),
])
def test_a_rule_that_fails_or_cannot_run_is_an_error(published, monkeypatch, field, rule):
    _with_rule(monkeypatch, field, rule)
    assert _result(published).errors
