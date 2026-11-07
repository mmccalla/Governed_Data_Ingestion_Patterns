"""Validation against the official ODCS, ODPS and pipeline specification JSON schemas (CI gates G2 to G4)."""
from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path

import jsonschema
import yaml

from .workspace import REPO_ROOT

SCHEMAS = {
    "odcs": REPO_ROOT / "schemas" / "odcs-json-schema-v3.1.0.json",
    "odps": REPO_ROOT / "schemas" / "odps-json-schema-v1.1.0.json",
    "pipeline": REPO_ROOT / "schemas" / "pipeline-spec.schema.json",
}


@lru_cache(maxsize=None)
def _validator(kind: str):
    schema = json.loads(SCHEMAS[kind].read_text())
    cls = jsonschema.validators.validator_for(schema)
    return cls(schema, format_checker=cls.FORMAT_CHECKER)


def load_yaml(path: str | Path) -> dict:
    with open(path) as fh:
        return yaml.safe_load(fh)


def errors(kind: str, doc: dict) -> list[str]:
    """Return a list of readable schema errors. An empty list means the document is valid."""
    out = []
    for e in sorted(_validator(kind).iter_errors(doc), key=lambda e: list(e.absolute_path)):
        where = "/".join(str(p) for p in e.absolute_path) or "(root)"
        out.append(f"{kind}: {where}: {e.message}")
    return out
