"""SP5 Sensitive Data Protector: classify with DPV terms from the contract and apply the action that CP2 decides."""
from __future__ import annotations

import hashlib
import hmac
import re

from . import policy
from .contract import Contract


def decide(contract: Contract, region: str, opa_url: str | None = None, *, receipt: dict | None = None) -> dict:
    """Ask CP2 for one action for each field (keep, remove, tokenise, truncate_postcode_district)."""
    fields = [{k: v for k, v in {"name": f.name, "classification": f.classification, "dpvCategory": f.dpv_category,
               "protection": f.protection, "legalBasis": f.custom.get("dpvLegalBasis")}.items()
               if v is not None} for f in contract.fields]
    inputs = {"fields": fields, "region": region}
    decision, decision_id = policy.decide("data.ingest.protect.decision", inputs, opa_url)
    expected = {f.name for f in contract.fields}
    if (not isinstance(decision, dict) or set(decision) != expected
            or any(not isinstance(a, str) or a not in ACTIONS for a in decision.values())):
        raise ValueError("protection policy is incomplete or contains an unknown action")
    for f in contract.fields:
        if f.protection is not None and decision[f.name] != f.protection:
            raise ValueError("protection policy contradicts an explicit contract action")
    if receipt is not None:
        receipt.update(decision_id=decision_id, input_sha256=policy.input_digest(inputs), result=decision)
    return decision


def tokenise(key: bytes, value) -> str | None:
    if value is None:
        return None
    return "tok_" + hmac.new(key, str(value).encode(), hashlib.sha256).hexdigest()[:32]


ACTIONS = frozenset({"keep", "remove", "tokenise", "truncate_postcode_district"})
INTERNAL_METADATA = frozenset({"_seq", "_at"})


POSTCODE = re.compile(r"([A-Z]{1,2}[0-9][A-Z0-9]?)(?:\s*[0-9][A-Z]{2})?")


def _postcode_district(value) -> str | None:
    """The first part of a UK postcode. A text that is not a UK postcode gives no value, so that no part of it stays."""
    match = POSTCODE.fullmatch(str(value or "").strip().upper())
    return match[1] if match else None


def apply(records: list[dict], actions: dict[str, str], key: bytes) -> list[dict]:
    out = []
    for r in records:
        p = {}
        for name, v in r.items():
            if name in INTERNAL_METADATA and name not in actions:
                p[name] = v
                continue
            a = actions.get(name)
            if not isinstance(a, str) or a not in ACTIONS:
                raise ValueError("protection action missing or unknown")
            if a == "remove":
                continue
            if a == "tokenise":
                p[name] = tokenise(key, v)
            elif a == "truncate_postcode_district":
                p[name] = _postcode_district(v)
            else:
                p[name] = v
        out.append(p)
    return out
