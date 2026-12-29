"""SP4 Validation Gate: apply the ODCS contract to parsed records (T1)."""
from __future__ import annotations

import datetime as dt
import math
import re
from dataclasses import dataclass, field
from decimal import Decimal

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

# The library metrics and arguments that this module can run.
FIELD_METRICS: dict[str, set[str]] = {"nullValues": set(), "missingValues": set(),
                                      "invalidValues": {"validValues", "pattern"}}
TABLE_METRICS: dict[str, set[str]] = {"rowCount": set()}


@dataclass
class Result:
    passed: list[dict] = field(default_factory=list)
    failed: list[tuple[dict, list[str]]] = field(default_factory=list)
    payload_errors: list[str] = field(default_factory=list)
    assertions: list[dict] = field(default_factory=list)

    @property
    def received(self) -> int:
        return len(self.passed) + len(self.failed)


INTEGER_BITS = {"smallint": 16, "int2": 16, "int": 32, "integer": 32, "int4": 32}      # each other type has 64 bits
INTEGER_TEXT = re.compile(r"\s*[+-]?[0-9]+\s*")
NUMBER_TEXT = re.compile(r"\s*[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?\s*")
EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)


def coerce(f: Field, value):
    """Convert a raw value to the contract type. Each target type has a list of source types. Raise ValueError when
    the value has a different type or when the conversion changes it (D28)."""
    if value is None or value == "":
        return None
    convert = {"string": _string, "integer": _integer, "number": _number, "boolean": _boolean, "date": _date,
               "timestamp": _timestamp}.get(f.logical_type)
    if convert is None:
        raise ValueError(f"unknown logical type {f.logical_type}")
    try:
        return convert(value, (f.physical_type or "").lower())
    except ArithmeticError as e:                         # overflow, infinity or not a number
        raise ValueError(f"outside the range of {f.physical_type or f.logical_type}") from e


def _refuse(value, target: str) -> ValueError:
    return ValueError(f"{type(value).__name__} is not {target}")


def _is_number(value) -> bool:
    return isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)


def _string(value, physical: str) -> str:
    if not isinstance(value, (str, int)) or isinstance(value, bool):
        raise _refuse(value, "text")
    text = str(value)
    limit = re.fullmatch(r"(?:var)?char\((\d+)\)", physical)
    if limit and len(text) > int(limit[1]):
        raise ValueError(f"longer than {physical}")
    return text


def _integer(value, physical: str) -> int:
    if not _is_number(value) and not (isinstance(value, str) and INTEGER_TEXT.fullmatch(value)):
        raise _refuse(value, "an integer")
    number = int(value)
    if not isinstance(value, str) and number != value:
        raise ValueError("not an integer")
    limit = 2 ** (INTEGER_BITS.get(physical, 64) - 1)
    if not -limit <= number < limit:
        raise ValueError(f"outside the range of {physical or 'bigint'}")
    return number


def _number(value, physical: str) -> Decimal | float:
    if not _is_number(value) and not (isinstance(value, str) and NUMBER_TEXT.fullmatch(value)):
        raise _refuse(value, "a number")
    if not physical.startswith("decimal"):
        number = float(value)
        if not math.isfinite(number) or (isinstance(value, int) and number != value):
            raise ValueError("outside the range of a double")
        return number
    precision, scale = (int(n) for n in re.findall(r"\d+", physical))
    exact = Decimal(str(value))
    if not exact.is_finite() or abs(exact) >= Decimal(10) ** (precision - scale):
        raise ValueError(f"outside {physical}")
    rounded = exact.quantize(Decimal(1).scaleb(-scale))
    if rounded != exact:
        raise ValueError(f"more than {scale} decimal places")
    return rounded


def _boolean(value, physical: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str) and value.lower() in ("true", "false"):
        return value.lower() == "true"
    raise _refuse(value, "a boolean")


def _date(value, physical: str) -> dt.date:
    if isinstance(value, dt.datetime):
        if value.time() != dt.time():
            raise ValueError("a date with a time of day")
        return value.date()
    if isinstance(value, dt.date):
        return value
    if isinstance(value, str):
        return dt.date.fromisoformat(value)
    raise _refuse(value, "a date")


def _timestamp(value, physical: str) -> dt.datetime:
    if isinstance(value, int) and not isinstance(value, bool):       # epoch milliseconds (Debezium source.ts_ms)
        return EPOCH + dt.timedelta(milliseconds=value)
    if isinstance(value, str):
        value = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, dt.datetime):
        raise _refuse(value, "a timestamp")
    return value if value.tzinfo else value.replace(tzinfo=dt.timezone.utc)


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


def _unsupported(rule: dict, metrics: dict[str, set[str]]) -> str | None:
    """Say why the code cannot run this ODCS rule. None means that it can, or that the rule is text for people."""
    kind = rule.get("type", "library")
    if kind == "text":
        return None
    operators = {k for k in rule if k.startswith("must")} - set(OPS)
    if operators:
        return f"operator {sorted(operators)}"
    if kind == "sql":
        return None
    if kind != "library" or rule.get("metric") not in metrics:
        return f"{kind} rule {rule.get('metric')}"
    arguments = set(rule.get("arguments") or {}) - metrics[rule["metric"]]
    if arguments:
        return f"{rule['metric']} with arguments {sorted(arguments)}"
    if rule.get("unit", "rows") != "rows":
        return f"unit {rule['unit']}"
    return None


def unsupported_rules(contract: Contract) -> list[str]:
    """Quality rules that ODCS permits but this code cannot run. A rule that does not run must not show as passed."""
    out = [(f.name, _unsupported(r, FIELD_METRICS)) for f in contract.fields for r in f.quality]
    out += [("table", _unsupported(r, TABLE_METRICS)) for r in contract.table_quality]
    return [f"unsupported quality rule: {name}: {why}" for name, why in out if why]


def _threshold_ok(rule: dict, count: int) -> bool:
    for op, fn in OPS.items():
        if op in rule:
            return fn(count, rule[op])
    return count == 0


def validate(records: list[dict], contract: Contract, *, metadata_fields: set[str] | None = None) -> Result:
    if unsupported := unsupported_rules(contract):
        raise ValueError("; ".join(unsupported))
    res = Result()
    fields = {f.name: f for f in contract.fields}
    metadata_fields = metadata_fields or set()
    extra = sorted({str(k) for r in records for k in r} - set(fields) - metadata_fields)
    if extra:
        at = next((r["_at"] for r in records if r.get("_at") and set(r) & set(extra)), None)
        # Fail closed: a field that is not in the contract stops the whole payload (common test "Schema drift").
        res.payload_errors.append(f"schema_drift: fields not in contract {extra}" + (f" at {at}" if at else ""))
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
            for rule in (q for q in f.quality if q.get("type") not in ("sql", "text")):
                if _violates(rule, v):
                    violations[(name, rule["metric"])] = violations.get((name, rule["metric"]), 0) + 1
                    if rule.get("severity", "error") == "error":
                        reasons.append(f"{rule['metric']}:{name}")
            typed[name] = v
        if reasons:
            res.failed.append((raw, reasons))
        else:
            res.passed.append({**typed, **{k: raw[k] for k in metadata_fields if k in raw}})
    # Property rules give one assertion each (OpenLineage dataQualityAssertions facet).
    for f in contract.fields:
        if f.required or f.primary_key:
            n = sum(1 for _, rs in res.failed if f"required:{f.name}" in rs)
            res.assertions.append({"assertion": "required", "column": f.name, "success": n == 0, "actual": str(n),
                "scope": "row"})
        for rule in (q for q in f.quality if q.get("type") not in ("sql", "text")):
            n = violations.get((f.name, rule["metric"]), 0)
            res.assertions.append({"assertion": rule["metric"], "column": f.name, "success": _threshold_ok(rule, n),
                                   "actual": str(n), "severity": rule.get("severity", "error"), "scope": "row"})
    sql_rules = [r for r in contract.table_quality if r.get("type") == "sql"]
    sql_rules += [r for f in contract.fields for r in f.quality if r.get("type") == "sql"]
    for rule in contract.table_quality:
        if rule.get("metric") == "rowCount":
            ok = _threshold_ok(rule, len(res.passed))
            res.assertions.append({"assertion": "rowCount", "success": ok, "actual": str(len(res.passed)),
                                   "severity": rule.get("severity", "error"), "scope": "table"})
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
