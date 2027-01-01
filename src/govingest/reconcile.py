"""SP8 Reconciliation Check: compare control totals between source, landing and the audit branch (D5)."""
from __future__ import annotations

import pyarrow as pa

from .sqlsafe import connect, ident

# A reference implementation, not an unbounded production table scan.
MAX_RECONCILIATION_ROWS = 100_000

SMALL_TABLE_DELETES = 10


def delete_limit(rows: int, fraction: float) -> int:
    """The largest number of deletes that one key comparison can do (D23): the fraction of the table or 10 rows, the
    larger of the two, but never all the rows. A fraction of 0 permits no deletes."""
    if not fraction:
        return 0
    return max(min(max(int(rows * fraction), SMALL_TABLE_DELETES), rows - 1), 0)


def check(expected_total: int | None, tolerance: int, received: int, passed: int, quarantined: int,
          audit: pa.Table, keys: list[str], compared_deletes: int = 0, delete_limit: int = 0,
          *, expected_state: pa.Table | None = None, suppressed: int = 0) -> dict:
    checks: list[dict] = []
    if expected_total is None:
        checks.append({"check": "source_total_present", "expected": "a total from controls.total_source",
                       "actual": None, "success": False})
    else:
        checks.append({"check": "source_total_equals_received", "expected": expected_total, "actual": received,
                       "success": abs(expected_total - received) <= tolerance})
    checks.append({"check": "received_equals_passed_plus_quarantined_plus_suppressed", "expected": received,
                   "actual": passed + quarantined + suppressed,
                   "success": received == passed + quarantined + suppressed})
    checks.append({"check": "key_comparison_deletes_within_limit", "expected": delete_limit,
                   "actual": compared_deletes, "success": compared_deletes <= delete_limit})
    con = connect()
    con.register("audit", audit)
    key_sql = ", ".join(ident(k) for k in keys)          # identifiers are checked, so the SQL text is safe
    # Reviewed: every identifier passed ident(), so the query text has no user-controlled SQL.
    query = "select count(*) from (select " + key_sql + " from audit group by " + key_sql + " having count(*) > 1)"  # nosec B608
    row = con.execute(query).fetchone()
    dups = row[0] if row else 0
    checks.append({"check": "no_duplicate_keys_in_audit_branch", "expected": 0, "actual": dups, "success": dups == 0})
    exact = expected_state is not None and state_matches(expected_state, audit, keys)
    checks.append({"check": "candidate_matches_expected_state", "expected": True,
                   "actual": exact, "success": exact})
    return {"success": all(c["success"] for c in checks), "checks": checks}


def _type(t: pa.DataType) -> pa.DataType:
    # Iceberg string is represented as Arrow string or large_string, depending on scanner.
    return pa.string() if pa.types.is_large_string(t) else t


def schema_matches(expected: pa.Schema, actual: pa.Schema) -> bool:
    """Compare the fields by name. The order can differ, because Iceberg puts a new column last."""
    def fields(schema: pa.Schema) -> dict:
        return {f.name: (_type(f.type), f.nullable) for f in schema}
    return len(expected) == len(actual) and fields(expected) == fields(actual)


def state_matches(expected: pa.Table, actual: pa.Table, keys: list[str]) -> bool:
    if (len(expected) != len(actual) or len(expected) > MAX_RECONCILIATION_ROWS
            or not schema_matches(expected.schema, actual.schema)):
        return False
    def keyed(table):
        rows = table.to_pylist()
        by_key = {tuple(r[k] for k in keys): r for r in rows}
        if len(by_key) != len(rows) or any(None in k for k in by_key):
            return None
        return by_key
    left, right = keyed(expected), keyed(actual)
    return left is not None and right is not None and left == right
