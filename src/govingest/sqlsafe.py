"""Safe SQL helpers for contract rules and reconciliation (DuckDB)."""
from __future__ import annotations

import re

import duckdb

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")


def ident(name: str) -> str:
    """Return a quoted SQL identifier. Reject a name that is not a plain identifier."""
    if not _IDENT.match(name):
        raise ValueError(f"not a valid SQL identifier: {name!r}")
    return f'"{name}"'


def connect() -> duckdb.DuckDBPyConnection:
    """In-memory DuckDB with no access to files, the network or extensions.

    Contract SQL rules come from reviewed contracts (gate G7), but the engine still must not reach outside the
    registered tables. lock_configuration stops a query from turning access back on."""
    con = duckdb.connect(config={"enable_external_access": False, "autoinstall_known_extensions": False,
                                 "autoload_known_extensions": False})
    con.execute("SET lock_configuration = true")
    return con
