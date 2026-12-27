"""A control that cannot run must fail. These tests give each gate an absent, unknown or lossy value."""
import copy
from pathlib import Path
from types import SimpleNamespace

import pytest
from conftest import REPO

from govingest import compat
from govingest.contract import Contract
from govingest.standards import errors, load_yaml
from govingest.validate import coerce, unsupported_rules, validate

CRM = REPO / "products/crm/crm-accounts/accounts.odcs.yaml"


def _field(logical, physical):
    return SimpleNamespace(name="x", logical_type=logical, physical_type=physical)


@pytest.mark.parametrize(("logical", "physical", "value"), [
    ("integer", "bigint", 3.7),
    ("integer", "bigint", 2**63),
    ("number", "decimal(12,2)", "10.019"),
    ("number", "decimal(12,2)", "12345678901.00"),
    ("number", "decimal(12,2)", "NaN"),
    ("string", "varchar(20)", "X" * 21),
])
def test_conversion_that_changes_or_cuts_a_value_is_refused(logical, physical, value):
    with pytest.raises(ValueError):
        coerce(_field(logical, physical), value)


@pytest.mark.parametrize(("logical", "physical", "value", "expected"), [
    ("integer", "bigint", 3.0, 3),
    ("integer", "bigint", "42", 42),
    ("number", "decimal(12,2)", "10.0100", "10.01"),
    ("number", "decimal(12,2)", 1234567890.12, "1234567890.12"),
    ("string", "varchar(20)", "X" * 20, "X" * 20),
])
def test_conversion_without_loss_is_accepted(logical, physical, value, expected):
    result = coerce(_field(logical, physical), value)
    assert result == expected or str(result) == expected


def _crm(change) -> Contract:
    doc = copy.deepcopy(load_yaml(CRM))
    change(doc)
    return Contract(doc, Path(CRM))


def _prop(doc, name):
    return next(p for p in doc["schema"][0]["properties"] if p["name"] == name)


@pytest.mark.parametrize("rule", [
    {"metric": "duplicateValues", "mustBe": 0},
    {"metric": "invalidValues", "arguments": {"minimum": 0}, "mustBe": 0},
    {"metric": "nullValues", "mustBeLessThan": 5, "unit": "percent"},
    {"metric": "nullValues", "mustNotBeBetween": [1, 2]},
    {"type": "custom", "engine": "soda", "implementation": "x"},
])
def test_quality_rule_that_the_code_cannot_run_is_refused(rule):
    contract = _crm(lambda d: _prop(d, "status").update(quality=[rule]))
    assert errors("odcs", contract.doc) == []                   # the ODCS schema permits the rule
    assert unsupported_rules(contract)
    with pytest.raises(ValueError, match="status"):
        validate([], contract)


def test_unsupported_table_rule_is_refused():
    contract = _crm(lambda d: d["schema"][0].update(quality=[
        {"metric": "duplicateValues", "arguments": {"properties": ["email"]}, "mustBe": 0}]))
    assert unsupported_rules(contract)


def test_text_rule_is_not_reported_as_passed():
    rule = {"type": "text", "description": "in the master list"}
    contract = _crm(lambda d: _prop(d, "status").update(quality=[rule]))
    assert unsupported_rules(contract) == []
    result = validate([], contract)
    assert not [a for a in result.assertions if a.get("column") == "status" and a["assertion"] != "required"]


def test_repository_contracts_use_supported_rules_only():
    for path in sorted((REPO / "products").glob("*/*/*.odcs.yaml")):
        assert unsupported_rules(Contract.load(path)) == [], path


def test_absent_classification_has_no_default():
    contract = _crm(lambda d: _prop(d, "status").pop("classification"))
    assert contract.field("status").classification is None


@pytest.mark.parametrize(("spec", "change"), [
    ("crm/crm-accounts/accounts", lambda k: k.update(key_comparision=True)),
    ("payments/payment-status/payment_events", lambda k: k.pop("timestamp_tolerance_seconds")),
    ("payments/payment-status/payment_events", lambda k: k.pop("partition_key")),
    ("oms/store-orders/orders", lambda k: k["table_include_list"].append("public.customers")),
])
def test_kit_with_an_unknown_or_absent_setting_is_refused(spec, change):
    doc = load_yaml(REPO / "products" / f"{spec}.pipeline.yaml")
    assert errors("pipeline", doc) == []
    change(doc["kit"])
    assert errors("pipeline", doc)


def _custom(doc, name, prop, value):
    next(c for c in _prop(doc, name)["customProperties"] if c["property"] == prop)["value"] = value


@pytest.mark.parametrize(("change", "text"), [
    (lambda d: _custom(d, "email", "protection", "remove"), "protection changed: email"),
    (lambda d: _prop(d, "email").pop("customProperties"), "protection changed: email"),
    (lambda d: _prop(d, "status").update(required=False), "field made optional: status"),
    (lambda d: d["schema"][0].pop("quality"), "quality rule removed or changed"),
])
def test_g5_finds_a_weaker_contract(change, text):
    problems = compat.check(Contract.load(CRM), _crm(change))
    assert any(text in p for p in problems), problems


def _rule(doc, name):
    return _prop(doc, name)["quality"][0]


def _new_field(doc, **extra):
    doc["schema"][0]["properties"].append(
        {"name": "phone", "logicalType": "string", "physicalType": "varchar(20)",
         "classification": "restricted", **extra})


@pytest.mark.parametrize(("change", "text"), [
    (lambda d: _prop(d, "email").update(classification="internal"), "email classification"),
    (lambda d: _prop(d, "email").pop("classification"), "email classification"),
    (lambda d: d["customProperties"][0].update(value="R-30D"), "retentionClass"),
    (lambda d: d["slaProperties"][0].update(value=1440), "slaProperties"),
    (lambda d: d["team"].update(members=[]), "owner removed"),
    (lambda d: _prop(d, "email").pop("quality"), "quality rule removed or changed: email"),
    (lambda d: _rule(d, "status").update(severity="warning"), "quality rule removed or changed: status"),
    (lambda d: _rule(d, "status").update(mustBeLessThan=_rule(d, "status").pop("mustBe") + 999),
     "quality rule removed or changed: status"),
    (lambda d: d["schema"][0]["quality"][0].update(mustBeLessThan=d["schema"][0]["quality"][0].pop("mustBe") + 999),
     "quality rule removed or changed"),
    (lambda d: _rule(d, "status")["arguments"]["validValues"].append("paused"),
     "quality rule removed or changed: status"),
    (lambda d: d["schema"][0].update(physicalName="other"), "physicalName"),
    (lambda d: d["schema"].append(d["schema"][0]), "schema objects"),
    (lambda d: d.update(settingOfALaterStandard=1), "settingOfALaterStandard"),
    (lambda d: _prop(d, "status").update(settingOfALaterStandard=1), "status settingOfALaterStandard"),
])
def test_g5_refuses_each_change_that_is_not_known_as_safe(change, text):
    problems = compat.check(Contract.load(CRM), _crm(change))
    assert any(text in p for p in problems), problems


@pytest.mark.parametrize("change", [
    lambda d: None,
    lambda d: d.update(description={"purpose": "new text"}),
    lambda d: d.update(status="deprecated"),
    lambda d: _prop(d, "status").update(description="new text", businessName="Status", examples=["active"]),
    lambda d: _rule(d, "status").update(description="new text"),
    lambda d: d["team"]["members"][0].update(username="new-owner@example.org"),
    _new_field,
    lambda d: _prop(d, "account_id").setdefault("quality", []).append({"metric": "nullValues", "mustBe": 0}),
    lambda d: d["schema"][0]["properties"].reverse(),
])
def test_g5_permits_the_changes_that_are_known_as_safe(change):
    assert compat.check(Contract.load(CRM), _crm(change)) == []
