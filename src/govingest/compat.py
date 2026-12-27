"""CI gate G5: contract compatibility. A breaking change needs a new major version (D20).

The gate permits only the changes that are known as safe: text for people (TEXT), the contract version, status and
name, team members while an owner stays, a new optional field and a new quality rule. It refuses each other change,
so a setting that this code does not know cannot change without a new major version (D28)."""
from __future__ import annotations

from .contract import Contract, Field, _custom

TEXT = {"description", "businessName", "tags", "examples", "authoritativeDefinitions"}
PROTECTION = {"dpvCategory", "protection", "dpvLegalBasis"}
CONTRACT_SAFE = TEXT | {"version", "status", "name", "team"}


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


def _protection(f: Field) -> tuple:
    return f.dpv_category, f.protection, f.custom.get("dpvLegalBasis")


def _without_text(value):
    if isinstance(value, dict):
        return {k: _without_text(v) for k, v in value.items() if k not in TEXT}
    return [_without_text(v) for v in value] if isinstance(value, list) else value


def _rules(c: Contract) -> list[tuple[str, dict]]:
    """Each quality rule with a label: the field name or the rule name."""
    return [*((r.get("name", "table"), _without_text(r)) for r in c.table_quality),
            *((f.name, _without_text(r)) for f in c.fields for r in f.quality)]


def _settings(item: dict, checked: set[str]) -> dict:
    """The settings that no other check examines. Custom properties get their own names."""
    out = {k: v for k, v in item.items() if k not in checked | {"customProperties"}}
    custom = {k: v for k, v in _custom(item.get("customProperties")).items() if k not in PROTECTION}
    return _without_text({**out, **{f"customProperties.{k}": v for k, v in custom.items()}})


def _other_changes(old: Contract, new: Contract) -> list[str]:
    old_p = {p["name"]: p for p in old.object["properties"]}
    new_p = {p["name"]: p for p in new.object["properties"]}
    by_field = {"name", "logicalType", "physicalType", "required", "primaryKey", "quality"} | TEXT
    top = CONTRACT_SAFE | {"schema"}
    pairs = [("contract", _settings(old.doc, top), _settings(new.doc, top)),
             ("schema", _settings(old.object, TEXT | {"properties", "quality"}),
              _settings(new.object, TEXT | {"properties", "quality"})),
             *((name, _settings(old_p[name], by_field), _settings(new_p[name], by_field))
               for name in old_p if name in new_p)]
    return [f"setting changed: {label} {key} {a.get(key)} to {b.get(key)}"
            for label, a, b in pairs for key in sorted(a.keys() | b.keys()) if a.get(key) != b.get(key)]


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
        if f.required and not n.required:
            out.append(f"field made optional: {name}")
        if _protection(n) != _protection(f):
            out.append(f"protection changed: {name} {_protection(f)} to {_protection(n)}")
        if n.primary_key != f.primary_key:
            out.append(f"primary key changed: {name}")
        old_q, new_q = _quality_args(f), _quality_args(n)
        old_vals, new_vals = set(old_q.get("validValues") or []), set(new_q.get("validValues") or [])
        removed = sorted(old_vals - new_vals)
        if removed:
            out.append(f"validValues removed: {name} {removed}")
        if "pattern" in new_q and new_q.get("pattern") != old_q.get("pattern"):
            out.append(f"pattern changed: {name}")
    for label, rule in _rules(old):
        if (label, rule) not in _rules(new) and (label not in old_f or label in new_f):    # else: field removed
            out.append(f"quality rule removed or changed: {label}")
    if _without_text(old.doc["schema"][1:]) != _without_text(new.doc["schema"][1:]):
        out.append("other schema objects changed")
    if old.owner() and not new.owner():
        out.append("owner removed")
    out += _other_changes(old, new)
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
