"""SP4 Validation Gate: apply the ODCS contract to parsed records (T1)."""
from __future__ import annotations

import datetime as dt
import re
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation

from .contract import Contract, Field

OPS = {
    "mustBe": lambda v, t: v == t,
    "mustNotBe": lambda v, t: v != t,
    "mustBeGreaterThan": lambda v, t: v > t,
    "mustBeGreaterOrEqualTo": lambda v, t: v >= t,
    "mustBeLessThan": lambda v, t: v < t,
    "mustBeLessOrEqualTo": lambda v, t: v <= t,
    "mustBeBetween": lambda v, t: t[0] <= v <= t[1],
}


@dataclass
class Result:
    passed: list[dict] = field(default_factory=list)
    failed: list[tuple[dict, list[str]]] = field(default_factory=list)
    payload_errors: list[str] = field(default_factory=list)
    assertions: list[dict] = field(default_factory=list)

    @property
    def received(self) -> int:
        return len(self.passed) + len(self.failed)


def coerce(f: Field, value):
    """Convert a raw value to the contract type. Raise ValueError when it does not fit."""
    if value is None or value == "":
        return None
    t = f.logical_type
    if t == "string":
        return str(value)
    if t == "integer":
        if isinstance(value, bool):
            raise ValueError("boolean is not integer")
        return int(value)
    if t == "number":
        if f.physical_type and f.physical_type.lower().startswith("decimal"):
            try:
                scale = int(re.findall(r"\d+", f.physical_type)[1])
                return Decimal(str(value)).quantize(Decimal(1).scaleb(-scale))
            except InvalidOperation as e:
                raise ValueError(str(e)) from e
        return float(value)
    if t == "boolean":
        if isinstance(value, bool):
            return value
        if str(value).lower() in ("true", "false"):
            return str(value).lower() == "true"
        raise ValueError(f"not boolean: {value}")
    if t == "date":
        return value if isinstance(value, dt.date) else dt.date.fromisoformat(str(value))
    if t == "timestamp":
        if isinstance(value, (int, float)):  # epoch milliseconds (Debezium source.ts_ms)
            return dt.datetime.fromtimestamp(value / 1000, tz=dt.timezone.utc)
        v = value if isinstance(value, dt.datetime) else dt.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return v if v.tzinfo else v.replace(tzinfo=dt.timezone.utc)
    raise ValueError(f"unknown logical type {t}")


def _violates(rule: dict, value) -> bool:
    metric = rule.get("metric")
    args = rule.get("arguments", {})
    if metric in ("nullValues", "missingValues"):
        return value is None
    if metric == "invalidValues":
        if value is None:
            return False
        if "validValues" in args and value not in args["validValues"]:
            return True
        if "pattern" in args and not re.fullmatch(args["pattern"], str(value)):
            return True
    return False


def _threshold_ok(rule: dict, count: int) -> bool:
    for op, fn in OPS.items():
        if op in rule:
            return fn(count, rule[op])
    return count == 0


def validate(records: list[dict], contract: Contract) -> Result:
    res = Result()
    fields = {f.name: f for f in contract.fields}
    extra = sorted({k for r in records for k in r if not str(k).startswith("_")} - set(fields))
    if extra:
        # Fail closed: a field that is not in the contract stops the whole payload (common test "Schema drift").
        res.payload_errors.append(f"schema_drift: fields not in contract {extra}")
        res.assertions.append({"assertion": "schema_conforms", "success": False, "actual": str(extra), "scope":
            "table"})
        return res
    violations: dict[tuple[str, str], int] = {}
    for raw in records:
        typed, reasons = {}, []
        for name, f in fields.items():
            try:
                v = coerce(f, raw.get(name))
            except (ValueError, TypeError) as e:
                reasons.append(f"type_error:{name}:{e}")
                continue
            if v is None and (f.required or f.primary_key):
                reasons.append(f"required:{name}")
            for rule in (q for q in f.quality if q.get("type") != "sql"):
                if _violates(rule, v):
                    violations[(name, rule["metric"])] = violations.get((name, rule["metric"]), 0) + 1
                    if rule.get("severity", "error") == "error":
                        reasons.append(f"{rule['metric']}:{name}")
            typed[name] = v
        if reasons:
            res.failed.append((raw, reasons))
        else:
            res.passed.append(typed)
    # Property rules give one assertion each (OpenLineage dataQualityAssertions facet).
    for f in contract.fields:
        if f.required or f.primary_key:
            n = sum(1 for _, rs in res.failed if f"required:{f.name}" in rs)
            res.assertions.append({"assertion": "required", "column": f.name, "success": n == 0, "actual": str(n),
                "scope": "row"})
        for rule in (q for q in f.quality if q.get("type") != "sql"):
            n = violations.get((f.name, rule["metric"]), 0)
            res.assertions.append({"assertion": rule["metric"], "column": f.name, "success": _threshold_ok(rule, n),
                                   "actual": str(n), "severity": rule.get("severity", "error"), "scope": "row"})
    sql_rules = [r for r in contract.table_quality if r.get("type") == "sql"]
    sql_rules += [r for f in contract.fields for r in f.quality if r.get("type") == "sql"]
    for rule in contract.table_quality:
        if rule.get("metric") == "rowCount":
            ok = _threshold_ok(rule, len(res.passed))
            res.assertions.append({"assertion": "rowCount", "success": ok, "actual": str(len(res.passed)), "scope":
                "table"})
    if sql_rules:
        # ODCS SQL rules run on the passed rows. The schema object name is the table name in the query.
        import pyarrow as pa

        from .sqlsafe import connect, ident
        con = connect()
        ident(contract.object["name"])                   # the table name must be a plain identifier
        batch = pa.Table.from_pylist(res.passed, schema=pa.schema([pa.field(f.name, f.arrow_type()) for f in
            contract.fields]))
        con.register(contract.object["name"], batch)
        for rule in sql_rules:
            fetched = con.execute(rule["query"]).fetchone()
            n = fetched[0] if fetched else 0
            res.assertions.append({"assertion": rule.get("name", "sql"), "success": _threshold_ok(rule, n),
                                   "actual": str(n), "severity": rule.get("severity", "error"), "scope": "table"})
    return res
