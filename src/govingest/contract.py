"""CP1 Contract Registry: read an ODCS 3.1 contract and give the rules that other modules need."""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from pathlib import Path

import pyarrow as pa

from .standards import load_yaml


def _custom(props: list | None) -> dict:
    return {p["property"]: p.get("value") for p in (props or [])}


@dataclass
class Field:
    name: str
    logical_type: str
    physical_type: str | None
    required: bool
    primary_key: bool
    pk_position: int
    classification: str | None
    quality: list = field(default_factory=list)
    custom: dict = field(default_factory=dict)

    @property
    def dpv_category(self) -> str | None:
        return self.custom.get("dpvCategory")

    @property
    def protection(self) -> str | None:
        return self.custom.get("protection")

    def arrow_type(self) -> pa.DataType:
        pt = (self.physical_type or "").lower()
        if m := re.match(r"decimal\((\d+),\s*(\d+)\)", pt):
            return pa.decimal128(int(m.group(1)), int(m.group(2)))
        integer_type = pa.int32() if pt in {"smallint", "int2", "int", "integer", "int4"} else pa.int64()
        return {
            "string": pa.string(), "integer": integer_type, "number": pa.float64(), "boolean": pa.bool_(),
            "date": pa.date32(), "timestamp": pa.timestamp("us", tz="UTC"),
        }[self.logical_type]


@dataclass
class Contract:
    doc: dict
    path: Path

    @classmethod
    def load(cls, path: str | Path) -> "Contract":
        return cls(load_yaml(path), Path(path))

    @property
    def id(self) -> str: return self.doc["id"]
    @property
    def version(self) -> str: return self.doc["version"]
    @property
    def major(self) -> int: return int(self.version.split(".")[0])
    @property
    def object(self) -> dict: return self.doc["schema"][0]
    @property
    def table_quality(self) -> list: return self.object.get("quality", [])

    @property
    def fields(self) -> list[Field]:
        out = []
        for p in self.object["properties"]:
            out.append(Field(
                name=p["name"], logical_type=p["logicalType"], physical_type=p.get("physicalType"),
                required=bool(p.get("required", False)), primary_key=bool(p.get("primaryKey", False)),
                pk_position=int(p.get("primaryKeyPosition", -1)), classification=p.get("classification"),
                quality=p.get("quality", []), custom=_custom(p.get("customProperties")),
            ))
        return out

    def field(self, name: str) -> Field:
        return next(f for f in self.fields if f.name == name)

    @property
    def keys(self) -> list[str]:
        return [f.name for f in sorted((f for f in self.fields if f.primary_key), key=lambda f: f.pk_position)]

    @property
    def retention_class(self) -> str | None:
        return _custom(self.doc.get("customProperties")).get("retentionClass")

    def trusted_fields(self) -> list[Field]:
        """Fields that reach the trusted table. A field with protection 'remove' does not."""
        return [f for f in self.fields if f.protection != "remove"]

    def arrow_schema(self) -> pa.Schema:
        return pa.schema([pa.field(f.name, f.arrow_type(), nullable=not (f.required or f.primary_key)) for f in
            self.trusted_fields()])

    def sla(self, prop: str):
        for s in self.doc.get("slaProperties", []):
            if s["property"] == prop:
                return s.get("value")
        return None

    def sha256(self) -> str:
        return hashlib.sha256(json.dumps(self.doc, sort_keys=True, default=str).encode()).hexdigest()

    def owner(self) -> str | None:
        for m in self.doc.get("team", {}).get("members", []):
            if m.get("role") == "Owner":
                return m.get("username")
        return None
