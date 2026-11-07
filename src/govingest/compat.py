"""CI gate G5: contract compatibility. A breaking change needs a new major version (D20)."""
from __future__ import annotations

from .contract import Contract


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
