"""SP5 Sensitive Data Protector: classify with DPV terms from the contract and apply the action that CP2 decides."""
from __future__ import annotations

import hashlib
import hmac

from . import policy
from .contract import Contract


def decide(contract: Contract, region: str, opa_url: str | None = None) -> dict:
    """Ask CP2 for one action for each field (keep, remove, tokenise, truncate_postcode_district)."""
    fields = [{k: v for k, v in {"name": f.name, "classification": f.classification, "dpvCategory": f.dpv_category,
               "protection": f.protection, "legalBasis": f.custom.get("dpvLegalBasis")}.items()
               if v is not None} for f in contract.fields]
    decision = policy.decide("data.ingest.protect.decision", {"fields": fields, "region": region}, opa_url)[0]
    return decision if isinstance(decision, dict) else {}


def _tokenise(key: bytes, value) -> str | None:
    if value is None:
        return None
    return "tok_" + hmac.new(key, str(value).encode(), hashlib.sha256).hexdigest()[:32]


def _postcode_district(value) -> str | None:
    if value is None:
        return None
    v = str(value).strip().upper()
    return v.split(" ")[0] if " " in v else v[:-3]


def apply(records: list[dict], actions: dict[str, str], key: bytes) -> list[dict]:
    out = []
    for r in records:
        p = {}
        for name, v in r.items():
            a = actions.get(name, "keep")
            if a == "remove":
                continue
            if a == "tokenise":
                p[name] = _tokenise(key, v)
            elif a == "truncate_postcode_district":
                p[name] = _postcode_district(v)
            else:
                p[name] = v
        out.append(p)
    return out
