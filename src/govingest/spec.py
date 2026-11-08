"""Pipeline specification: load, validate and bind to its contract and data product descriptor."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from .contract import Contract
from .standards import errors, load_yaml


def _expand(obj):
    """Expand ${VAR} in source settings, so one specification works in each environment."""
    if isinstance(obj, str):
        return os.path.expandvars(obj)
    if isinstance(obj, dict):
        return {k: _expand(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_expand(v) for v in obj]
    return obj


@dataclass
class Pipeline:
    spec: dict
    path: Path
    contract: Contract
    product: dict
    raw_spec: dict          # before ${VAR} expansion: the assembler keeps the references

    @classmethod
    def load(cls, path: str | Path) -> "Pipeline":
        path = Path(path)
        raw = load_yaml(path)
        spec = dict(raw, source=_expand(raw["source"]))
        problems = errors("pipeline", spec)
        if problems:
            raise ValueError("; ".join(problems))
        contract = Contract.load(path.parent / spec["contract"]["path"])
        product = load_yaml(path.parent / spec["product"]["path"])
        return cls(spec, path, contract, product, raw)

    @property
    def id(self) -> str: return self.spec["pipeline_id"]
    @property
    def pattern(self) -> str: return self.spec["pattern_id"]
    @property
    def kit(self) -> dict: return self.spec.get("kit", {})
    @property
    def target(self) -> dict: return self.spec["target"]

    def output_port(self) -> dict:
        name = self.spec["product"]["output_port"]
        return next(p for p in self.product.get("outputPorts", []) if p["name"] == name)
