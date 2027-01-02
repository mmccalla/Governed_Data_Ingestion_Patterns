"""SP7 Trusted Writer: write-audit-publish with Iceberg branches (DP9)."""
from __future__ import annotations

import datetime as dt
import os
from dataclasses import dataclass, field
from functools import reduce

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError
from pyiceberg.expressions import And, EqualTo, In, Or

from .contract import Contract
from .platform import Platform, load_iceberg_catalog
from .reconcile import MAX_RECONCILIATION_ROWS, schema_matches


class PublishConflict(Exception):
    """The main branch moved after staging. Examine the assumptions again, then retry (Iceberg spec)."""


def catalog(plat: Platform | None = None) -> Catalog:
    """The Iceberg catalogue from PyIceberg configuration (PYICEBERG_CATALOG__GOVINGEST__* environment variables).
    In Kubernetes this is the Lakekeeper Iceberg REST catalogue. Tests can use a SQL catalogue on Postgres."""
    return load_iceberg_catalog(os.environ.get("GOVINGEST_CATALOG", "govingest"))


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
    columns_added: list[str] = field(default_factory=list)
    expected_state: pa.Table | None = None


def utc_order(value):
    """Normalize timestamps to UTC datetime. Leave other values unchanged."""
    if isinstance(value, dt.datetime):
        return value if value.tzinfo else value.replace(tzinfo=dt.timezone.utc)
    if isinstance(value, str):
        try:
            parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=dt.timezone.utc)
        except ValueError:
            return value
    if isinstance(value, (int, float)) and value > 10_000_000_000:  # epoch milliseconds
        return dt.datetime.fromtimestamp(value / 1000, tz=dt.timezone.utc)
    return value


def _seq_of(row: dict) -> tuple:
    seq = row.get("_seq")
    return tuple(seq) if seq is not None else (0, 0, 0)


def _public_row(row: dict) -> dict:
    return {k: v for k, v in row.items() if not str(k).startswith("_")}


def _dedupe_latest(rows: list[dict], keys: list[str], order_field: str | None) -> list[dict]:
    """Keep one row for each key (the latest by order field, then sequence). MERGE fails on duplicate source keys."""
    latest: dict[tuple, dict] = {}
    for r in rows:
        k = tuple(r[c] for c in keys)
        if k not in latest:
            latest[k] = r
            continue
        if not order_field:
            latest[k] = r
            continue
        new_o, old_o = utc_order(r.get(order_field)), utc_order(latest[k].get(order_field))
        if new_o is None:
            continue
        if old_o is None or new_o > old_o or (new_o == old_o and _seq_of(r) >= _seq_of(latest[k])):
            latest[k] = r
    return list(latest.values())


def net_state(upserts: list[dict], delete_keys: list[tuple], keys: list[str], order_field: str | None,
              delete_orders: dict | None = None,
              delete_seqs: dict | None = None) -> tuple[list[dict], list[tuple], dict]:
    """Compute the final per-key net state in sequence order before Iceberg writes."""
    delete_orders = dict(delete_orders or {})
    delete_seqs = dict(delete_seqs or {})
    events: list[tuple[tuple, str, object]] = []
    for row in (_dedupe_latest(upserts, keys, order_field) if order_field else upserts):
        events.append((_seq_of(row), "upsert", row))
    for i, key in enumerate(delete_keys):
        events.append((tuple(delete_seqs.get(key, (0, 0, 10**9 + i))), "delete", key))
    events.sort(key=lambda item: item[0])
    latest_upsert: dict[tuple, dict] = {}
    latest_delete: dict[tuple, object] = {}
    last_op: dict[tuple, str] = {}
    for _seq, kind, payload in events:
        if kind == "upsert":
            row = payload if isinstance(payload, dict) else {}
            key = tuple(row[c] for c in keys)
            latest_upsert[key] = row
            last_op[key] = "upsert"
        else:
            key = payload if isinstance(payload, tuple) else tuple()
            latest_delete[key] = delete_orders.get(key)
            last_op[key] = "delete"
    net_upserts, net_deletes, net_delete_orders = [], [], {}
    for key, op in last_op.items():
        if op == "upsert":
            net_upserts.append(latest_upsert[key])
        else:
            net_deletes.append(key)
            if key in latest_delete:
                net_delete_orders[key] = latest_delete[key]
    return net_upserts, net_deletes, net_delete_orders


def _key_filter(keys: list[str], key_values: list[tuple]):
    if len(keys) == 1:
        return In(keys[0], [k[0] for k in key_values])  # type: ignore[call-arg, arg-type]
    rows: list = [reduce(And, [EqualTo(c, v) for c, v in zip(keys, kv)])  # type: ignore[call-arg, arg-type]
                  for kv in key_values]
    while len(rows) > 1:                           # join in pairs: a chain of Or is too deep for many keys
        rows = [Or(*rows[i:i + 2]) if i + 1 < len(rows) else rows[i] for i in range(0, len(rows), 2)]
    return rows[0]


def load_or_create(plat: Platform, contract: Contract, table: str):
    cat = catalog(plat)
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


def _add_columns(t, contract: Contract) -> list[str]:
    """Add a column for each new optional field of the contract. Rows that exist have no value in it. A new required
    field needs a new major version and a new table (D20), because the old rows cannot have a value."""
    schema = contract.arrow_schema()
    new = [f for f in schema if f.name not in t.schema().column_names]
    if required := [f.name for f in new if not f.nullable]:
        raise ValueError(f"new required field {', '.join(required)} on an existing table: use a new major version")
    if new:
        with t.update_schema() as update:
            update.union_by_name(pa.schema(new))        # only the new fields: other columns must not change
    return [f.name for f in new]


def _existing_orders(t, keys: list[str], order_field: str | None, incoming_keys: list[tuple], base: int) -> dict:
    if not order_field or not incoming_keys:
        return {}
    rows = t.scan(snapshot_id=base, selected_fields=(*keys, order_field),
                  row_filter=_key_filter(keys, incoming_keys)).to_arrow().to_pylist()
    return {tuple(r[k] for k in keys): utc_order(r.get(order_field)) for r in rows}


def stage(plat: Platform, contract: Contract, table: str, run_id: str, upserts: list[dict], delete_keys: list[tuple],
          order_field: str | None, props: dict, delete_orders: dict | None = None,
          delete_seqs: dict | None = None) -> Staged:
    t = load_or_create(plat, contract, table)
    columns_added = _add_columns(t, contract)
    base = t.metadata.refs["main"].snapshot_id
    branch = f"audit_{run_id.replace('-', '')}"
    t.manage_snapshots().create_branch(base, branch).commit()
    try:
        t = catalog(plat).load_table(ident(table))
        keys = contract.keys
        snap_props = {"govingest.run_id": run_id, "govingest.contract_version": contract.version, **props}
        rows, delete_keys, delete_orders = net_state(
            upserts, delete_keys, keys, order_field, delete_orders, delete_seqs)
        incoming_keys = [tuple(r[c] for c in keys) for r in rows] + list(delete_keys)
        existing = _existing_orders(t, keys, order_field, incoming_keys, base)
        kept_rows = []
        for r in rows:
            key = tuple(r[c] for c in keys)
            incoming = utc_order(r.get(order_field)) if order_field else None
            current = existing.get(key)
            if current is not None and incoming is not None and incoming < current:
                continue
            kept_rows.append(_public_row(r))
        kept_deletes = []
        for key in delete_keys:
            delete_order = utc_order((delete_orders or {}).get(key))
            current = existing.get(key)
            if current is not None and delete_order is not None and delete_order < current:
                continue
            kept_deletes.append(key)
        # Read the pinned base independently of the write, then apply the approved net delta.
        # A whole-table witness is intentionally bounded; exceed it and deny, never silently sample.
        expected = t.scan(snapshot_id=base, limit=MAX_RECONCILIATION_ROWS + 1).to_arrow()
        if len(expected) > MAX_RECONCILIATION_ROWS:
            raise ValueError("T5: reference reconciliation bound exceeded")
        schema = contract.arrow_schema()
        actual_schema = t.schema().as_arrow()
        if not schema_matches(schema, actual_schema):
            raise ValueError("T5: physical table schema differs from the contract")
        state = {tuple(r[k] for k in keys): r for r in expected.to_pylist()}
        if len(state) != len(expected):
            raise ValueError("T5: duplicate key in pinned base")
        for key in kept_deletes:
            state.pop(key, None)
        for row in kept_rows:
            state[tuple(row[k] for k in keys)] = row
        if len(state) > MAX_RECONCILIATION_ROWS:
            raise ValueError("T5: candidate reconciliation bound exceeded")
        expected = pa.Table.from_pylist(list(state.values()), schema=schema)
        main = t.metadata.snapshot_by_id(base)
        if main and main.schema_id != t.metadata.current_schema_id:
            # upsert reads the branch with the schema of its last snapshot: give the branch the current schema first
            t.append(contract.arrow_schema().empty_table(), branch=branch, snapshot_properties=snap_props)
            t = catalog(plat).load_table(ident(table))
        n_up = 0
        if kept_deletes:
            t.delete(_key_filter(keys, kept_deletes), branch=branch, snapshot_properties=snap_props)
            t = catalog(plat).load_table(ident(table))
        if kept_rows:
            data = pa.Table.from_pylist(kept_rows, schema=contract.arrow_schema())
            t.upsert(data, join_cols=keys, branch=branch, snapshot_properties=snap_props)
            n_up = len(kept_rows)
        t = catalog(plat).load_table(ident(table))
        return Staged(table, branch, base, t.metadata.refs[branch].snapshot_id, n_up, len(kept_deletes),
                      columns_added, expected)
    except Exception:
        t = catalog(plat).load_table(ident(table))
        if branch in t.metadata.refs:
            t.manage_snapshots().remove_branch(branch).commit()
        raise


def read_branch(plat: Platform, staged: Staged, columns: list[str]) -> pa.Table:
    t = catalog(plat).load_table(ident(staged.table))
    return t.scan(snapshot_id=staged.audit_snapshot, selected_fields=tuple(columns),
                  limit=MAX_RECONCILIATION_ROWS + 1).to_arrow()


def publish(plat: Platform, staged: Staged) -> int:
    t = catalog(plat).load_table(ident(staged.table))
    if t.metadata.refs["main"].snapshot_id != staged.base_snapshot:
        raise PublishConflict(f"main moved from {staged.base_snapshot}")
    t.manage_snapshots().set_current_snapshot(snapshot_id=staged.audit_snapshot).remove_branch(staged.branch).commit()
    return staged.audit_snapshot


def discard(plat: Platform, staged: Staged | None) -> None:
    if staged is None:
        return
    t = catalog(plat).load_table(ident(staged.table))
    if staged.branch in t.metadata.refs:
        t.manage_snapshots().remove_branch(staged.branch).commit()


def roll_back(plat: Platform, table: str, base: int, candidate: int, branch: str) -> None:
    """Remove a candidate that has no release. Main goes back to the base snapshot. It is safe to repeat.
    A main snapshot that is neither the base nor the candidate comes from a different writer: do not change it."""
    t = catalog(plat).load_table(ident(table))
    main = t.metadata.refs["main"].snapshot_id
    if main not in (base, candidate):
        raise PublishConflict("main is not the candidate and not its base snapshot")
    if main != base:
        t.manage_snapshots().set_current_snapshot(snapshot_id=base).commit()
        t = catalog(plat).load_table(ident(table))
    if branch in t.metadata.refs:
        t.manage_snapshots().remove_branch(branch).commit()


RELEASE_PROPERTY = "govingest.release"


def holds_release(plat: Platform, table: str, run_id: str, snapshot: int) -> bool:
    """True when main has the rows of this release, or these rows without the keys that erasures deleted."""
    main = catalog(plat).load_table(ident(table)).current_snapshot()
    if main is None:
        return False
    summary = main.summary.additional_properties if main.summary else {}
    return main.snapshot_id == snapshot or summary.get(RELEASE_PROPERTY) == run_id


def erase(plat: Platform, contract: Contract, table: str, key_values: list[tuple],
          release_run_id: str | None = None, journal: tuple | None = None) -> dict:
    """GV3 erasure. Delete the rows on main. Expire the older snapshots. Then delete the data files that no
    snapshot refers to now, because snapshot expiry does not delete files (Iceberg maintenance)."""
    t = catalog(plat).load_table(ident(table))
    before = {r["file_path"] for r in t.inspect.all_files().to_pylist()}
    # File paths disappear from metadata on expiry. Journal first, even on retry.
    if journal:
        store, pipeline_id, work = journal
        before.update(work.get("files", []))
        work["files"] = sorted(before)
        store.erasure_phase(pipeline_id, work)
        for ref in set(t.metadata.refs) - {"main"}:
            if not ref.startswith("audit_") or len(ref) != 38 or not all(c in "0123456789abcdef" for c in ref[6:]):
                raise PublishConflict("unexpected snapshot reference prevents erasure")
            t.manage_snapshots().remove_branch(ref).commit()
            t = catalog(plat).load_table(ident(table))
    row_filter = _key_filter(contract.keys, key_values)
    total, rows = t.scan().count(), t.scan(row_filter=row_filter).count()
    release = {RELEASE_PROPERTY: release_run_id} if release_run_id else {}
    t.delete(row_filter, snapshot_properties={"govingest.op": "erasure", **release})
    t = catalog(plat).load_table(ident(table))
    current = t.current_snapshot()
    if current is None:
        raise RuntimeError("erase: table has no current snapshot")
    if t.scan().count() != total - rows or t.scan(row_filter=row_filter).count():
        raise RuntimeError("erase: the table is not the earlier table without the key")
    keep = current.snapshot_id
    older_than = dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=1)
    t.maintenance.expire_snapshots().older_than(older_than).commit()
    t = catalog(plat).load_table(ident(table))
    live = {r["file_path"] for r in t.inspect.all_files().to_pylist()}
    if len(t.metadata.snapshots) != 1 or set(t.metadata.refs) != {"main"}:
        raise PublishConflict("erasure left other snapshot references")
    removed = sorted(before - live)
    for path in removed:
        if t.io.new_input(path).exists():
            t.io.delete(path)
        if t.io.new_input(path).exists():
            raise RuntimeError("erasure did not remove a data file")
    return {"rows_deleted": rows, "current_snapshot": keep, "snapshots_left": len(t.metadata.snapshots),
            "data_files_deleted": len(removed)}


def committed_snapshot(plat: Platform, pipeline_id: str, table: str) -> int:
    return int(committed_receipt(plat, pipeline_id, table)[1]["current_snapshot_id"])


def committed_receipt(plat: Platform, pipeline_id: str, table: str) -> tuple[dict, dict]:
    """Resolve only an integrity-verified durable release, never Iceberg main by default.

    The caller must independently enforce publisher/consumer identity separation.
    """
    import hashlib
    import json

    from .evidence import Recorder
    from .position import PositionStore

    if plat.region != "local":
        from . import residency
        from .platform import REPO_ROOT
        from .spec import Pipeline

        products = (Pipeline.load(path) for path in (REPO_ROOT / "products").glob("*/*/*.pipeline.yaml"))
        matches = [p for p in products if p.id == pipeline_id]
        if len(matches) != 1 or matches[0].target["table"] != table:
            raise residency.ResidencyDenied("unknown or ambiguous release target")
        residency.observe(matches[0], plat)
    intent = PositionStore(plat.position_dsn).committed_release(pipeline_id)
    if intent is None:
        raise ValueError("no committed release")
    run_id, snapshot = intent["run_id"], intent["snapshot"]
    record = Recorder(plat).existing_record(pipeline_id, run_id)
    if record is None:
        raise ValueError("committed release is missing its evidence")
    rec = record["record"]
    if rec.get("requires_final_authorization"):
        from .policy import check_authorization

        try:
            check_authorization(intent, intent["authorization"])
        except (KeyError, TypeError) as exc:
            raise ValueError("missing commit authorization") from exc
    entry_bytes = plat.catalogue.get(f"releases/{table}/{run_id}.json")
    entry = json.loads(entry_bytes)
    if (rec["status"] != "published" or rec["main_snapshot_id"] != snapshot
            or entry["table"] != table or entry["last_run_id"] != run_id
            or entry["current_snapshot_id"] != snapshot
            or rec["catalogue_receipt_sha256"] != hashlib.sha256(entry_bytes).hexdigest()
            or not Recorder(plat).verify_complete(run_id, pipeline_id, table, snapshot,
                                                  rec["policy_decision_id"], rec["criterion_results"])):
        raise ValueError("committed release evidence does not match")
    t = catalog(plat).load_table(ident(table))
    if t.metadata.snapshot_by_id(snapshot) is None:
        raise ValueError("committed release snapshot is unavailable")
    if not PositionStore(plat.position_dsn).is_release_committed(pipeline_id, run_id):
        raise ValueError("release revoked")
    return record, entry


def read_committed(plat: Platform, pipeline_id: str, table: str) -> pa.Table:
    """Reference consumer path; the backing catalogue must not be exposed directly to consumers."""
    snapshot = committed_snapshot(plat, pipeline_id, table)
    result = catalog(plat).load_table(ident(table)).scan(snapshot_id=snapshot).to_arrow()
    if committed_snapshot(plat, pipeline_id, table) != snapshot:
        raise ValueError("release changed while reading")
    return result
