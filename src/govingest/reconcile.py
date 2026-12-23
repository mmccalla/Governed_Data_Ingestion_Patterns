"""SP8 Reconciliation Check: compare control totals between source, landing and the audit branch (D5)."""
from __future__ import annotations

import pyarrow as pa

from .sqlsafe import connect, ident


def check(expected_total: int | None, tolerance: int, received: int, passed: int, quarantined: int,
          audit: pa.Table, keys: list[str]) -> dict:
    checks = []
    if expected_total is not None:
        checks.append({"check": "source_total_equals_received", "expected": expected_total, "actual": received,
                       "success": abs(expected_total - received) <= tolerance})
    checks.append({"check": "received_equals_passed_plus_quarantined", "expected": received,
                   "actual": passed + quarantined, "success": received == passed + quarantined})
    con = connect()
    con.register("audit", audit)
    key_sql = ", ".join(ident(k) for k in keys)          # identifiers are checked, so the SQL text is safe
    # Reviewed: every identifier passed ident(), so the query text has no user-controlled SQL.
    query = "select count(*) from (select " + key_sql + " from audit group by " + key_sql + " having count(*) > 1)"  # nosec B608
    row = con.execute(query).fetchone()
    dups = row[0] if row else 0
    checks.append({"check": "no_duplicate_keys_in_audit_branch", "expected": 0, "actual": dups, "success": dups == 0})
    return {"success": all(c["success"] for c in checks), "checks": checks}
