"""CI gate G5: contract compatibility. A breaking change needs a new major version (D20)."""
from __future__ import annotations

from .contract import Contract


def _quality_args(field) -> dict:
    args = {}
    for item in field.quality:
        payload = item.get("arguments") or {}
        if "validValues" in payload:
            args["validValues"] = list(payload["validValues"])
        if "pattern" in payload:
            args["pattern"] = payload["pattern"]
        if "validValues" in item:
            args["validValues"] = list(item["validValues"])
        if "pattern" in item:
            args["pattern"] = item["pattern"]
    return args


def breaking_changes(old: Contract, new: Contract) -> list[str]:
    old_f = {f.name: f for f in old.fields}
    new_f = {f.name: f for f in new.fields}
    out = []
    for name, f in old_f.items():
        if name not in new_f:
            out.append(f"field removed: {name}")
            continue
        n = new_f[name]
        if (n.logical_type, n.physical_type) != (f.logical_type, f.physical_type):
            out.append(f"type changed: {name} {f.logical_type}/{f.physical_type} to {n.logical_type}/{n.physical_type}")
        if n.required and not f.required:
            out.append(f"field made required: {name}")
        if n.primary_key != f.primary_key:
            out.append(f"primary key changed: {name}")
        old_q, new_q = _quality_args(f), _quality_args(n)
        old_vals, new_vals = set(old_q.get("validValues") or []), set(new_q.get("validValues") or [])
        removed = sorted(old_vals - new_vals)
        if removed:
            out.append(f"validValues removed: {name} {removed}")
        if "pattern" in new_q and new_q.get("pattern") != old_q.get("pattern"):
            out.append(f"pattern changed: {name}")
    for name, n in new_f.items():
        if name not in old_f and n.required:
            out.append(f"new required field: {name}")
    return out


def check(old: Contract, new: Contract) -> list[str]:
    """Return gate failures. Breaking changes are allowed only with a higher major version."""
    changes = breaking_changes(old, new)
    if changes and new.major <= old.major:
        return [f"breaking change without new major version ({old.version} to {new.version}): {c}" for c in changes]
    return []
