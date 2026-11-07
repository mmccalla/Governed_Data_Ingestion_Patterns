"""SP7 Trusted Writer: write-audit-publish with Iceberg branches (DP9)."""
from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from functools import reduce

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError
from pyiceberg.expressions import And, EqualTo, In, Or

from .contract import Contract
from .workspace import Workspace


class PublishConflict(Exception):
    """The main branch moved after staging. Examine the assumptions again, then retry (Iceberg spec)."""


def catalog(ws: Workspace) -> SqlCatalog:
    return SqlCatalog("govingest", uri=f"sqlite:///{ws.warehouse / 'catalog.db'}", warehouse=f"file://{ws.warehouse}")


def ident(table: str) -> tuple[str, str]:
    ns, name = table.rsplit(".", 1)
    return ns.replace(".", "_"), name   # trusted.crm.accounts -> (trusted_crm, accounts)


@dataclass
class Staged:
    table: str
    branch: str
    base_snapshot: int
    audit_snapshot: int
    rows_upserted: int
    rows_deleted: int


def _dedupe_latest(rows: list[dict], keys: list[str], order_field: str | None) -> list[dict]:
    """Keep one row for each key (the latest by order field). MERGE fails on duplicate source keys."""
    latest: dict[tuple, dict] = {}
    for r in rows:
        k = tuple(r[c] for c in keys)
        if k not in latest or (order_field and r.get(order_field) is not None and
                               (latest[k].get(order_field) is None or r[order_field] >= latest[k][order_field])):
            latest[k] = r
    return list(latest.values())


def _key_filter(keys: list[str], key_values: list[tuple]):
    if len(keys) == 1:
        return In(keys[0], [k[0] for k in key_values])
    return reduce(Or, [reduce(And, [EqualTo(c, v) for c, v in zip(keys, kv)]) for kv in key_values])


def load_or_create(ws: Workspace, contract: Contract, table: str):
    cat = catalog(ws)
    ns, name = ident(table)
    try:
        cat.create_namespace(ns)
    except NamespaceAlreadyExistsError:
        pass
    try:
        t = cat.load_table((ns, name))
    except NoSuchTableError:
        t = cat.create_table((ns, name), schema=contract.arrow_schema(),
                             properties={"govingest.contract_id": contract.id})
    if t.current_snapshot() is None:
        t.append(contract.arrow_schema().empty_table(), snapshot_properties={"govingest.op": "init"})
        t = cat.load_table((ns, name))
    return t


def stage(ws: Workspace, contract: Contract, table: str, run_id: str, upserts: list[dict], delete_keys: list[tuple],
          order_field: str | None, props: dict) -> Staged:
    t = load_or_create(ws, contract, table)
    base = t.metadata.refs["main"].snapshot_id
    branch = f"audit_{run_id.replace('-', '')}"
    t.manage_snapshots().create_branch(base, branch).commit()
    t = catalog(ws).load_table(ident(table))
    keys = contract.keys
    snap_props = {"govingest.run_id": run_id, "govingest.contract_version": contract.version, **props}
    rows = _dedupe_latest(upserts, keys, order_field)
    n_up = 0
    if rows:
        data = pa.Table.from_pylist(rows, schema=contract.arrow_schema())
        t.upsert(data, join_cols=keys, branch=branch, snapshot_properties=snap_props)
        n_up = len(rows)
    if delete_keys:
        t = catalog(ws).load_table(ident(table))
        t.delete(_key_filter(keys, delete_keys), branch=branch, snapshot_properties=snap_props)
    t = catalog(ws).load_table(ident(table))
    return Staged(table, branch, base, t.metadata.refs[branch].snapshot_id, n_up, len(delete_keys))


def read_branch(ws: Workspace, staged: Staged) -> pa.Table:
    t = catalog(ws).load_table(ident(staged.table))
    return t.scan(snapshot_id=staged.audit_snapshot).to_arrow()


def publish(ws: Workspace, staged: Staged) -> int:
    t = catalog(ws).load_table(ident(staged.table))
    if t.metadata.refs["main"].snapshot_id != staged.base_snapshot:
        raise PublishConflict(f"main moved from {staged.base_snapshot}")
    t.manage_snapshots().set_current_snapshot(snapshot_id=staged.audit_snapshot).remove_branch(staged.branch).commit()
    return staged.audit_snapshot


def discard(ws: Workspace, staged: Staged | None) -> None:
    if staged is None:
        return
    t = catalog(ws).load_table(ident(staged.table))
    if staged.branch in t.metadata.refs:
        t.manage_snapshots().remove_branch(staged.branch).commit()


def erase(ws: Workspace, contract: Contract, table: str, key_values: list[tuple]) -> dict:
    """GV3 erasure: delete rows on main, then expire older snapshots so that old data files are not referenced."""
    t = catalog(ws).load_table(ident(table))
    t.delete(_key_filter(contract.keys, key_values), snapshot_properties={"govingest.op": "erasure"})
    t = catalog(ws).load_table(ident(table))
    keep = t.current_snapshot().snapshot_id
    older_than = dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=1)
    t.maintenance.expire_snapshots().older_than(older_than).commit()
    t = catalog(ws).load_table(ident(table))
    return {"current_snapshot": keep, "snapshots_left": len(t.metadata.snapshots)}
