"""AQ5 Table Snapshot Reader (pattern P5): read committed Iceberg snapshots after the last position.

Only the ancestors of the current snapshot are part of the table state (Iceberg spec). Snapshots on other
branches and rolled-back snapshots are not. Replace snapshots (compaction) do not change data, so the reader
ignores them. The first run, an overwrite or delete snapshot, or a position that is not in the history starts a
full compare (D13)."""
from __future__ import annotations

import io

import pyarrow as pa
import pyarrow.parquet as pq

from ..platform import load_iceberg_catalog
from . import Acquired, Parsed, Payload


def _source_table(ctx):
    """The partner catalogue comes from PyIceberg configuration, for example PYICEBERG_CATALOG__PARTNER__URI
    and PYICEBERG_CATALOG__PARTNER__CREDENTIAL (an Iceberg REST catalogue that the partner shares)."""
    src = ctx.pipeline.spec["source"]
    return load_iceberg_catalog(src["catalog_name"]).load_table(tuple(src["table"].split(".")))


def _parquet(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def _since(t, last) -> tuple[list, bool]:
    """The ancestors of the current snapshot after the last position, oldest first. The second value is False
    when the history does not reach the last position."""
    by_id = {s.snapshot_id: s for s in t.metadata.snapshots}
    snaps: list = []
    snap = t.current_snapshot()
    while snap is not None and snap.snapshot_id != last:
        snaps.append(snap)
        if snap.parent_snapshot_id == last:
            break
        snap = by_id.get(snap.parent_snapshot_id)
    return snaps[::-1], last is not None and snap is not None


def acquire(ctx) -> Acquired:
    t = _source_table(ctx)
    last = ctx.position
    snaps, reached = _since(t, last)
    if not snaps:
        return Acquired(payloads=[], new_position=last, control_total=0)
    ops = [s.summary.operation.value for s in snaps]
    head = snaps[-1]
    if not reached or any(o in ("overwrite", "delete") for o in ops):
        scan = t.scan(snapshot_id=head.snapshot_id)
        data = scan.to_arrow()
        return Acquired(payloads=[Payload("full-compare.parquet", _parquet(data),
                                         {"snapshot_id": head.snapshot_id, "ops": ops})],
                        new_position=head.snapshot_id, control_total=scan.count(), full_compare=True)
    payloads, total = [], 0
    for s in snaps:
        if s.summary.operation.value == "replace":
            continue                                      # compaction: no data change
        entries = t.inspect.entries(snapshot_id=s.snapshot_id).to_pylist()
        added = [e["data_file"]["file_path"] for e in entries if e["status"] == 1 and e["snapshot_id"] == s.snapshot_id]
        tables = [pq.read_table(t.io.new_input(f).open()) for f in added]
        if tables:
            data = pa.concat_tables(tables)
            payloads.append(Payload(f"snapshot-{s.snapshot_id}.parquet", _parquet(data),
                                    {"snapshot_id": s.snapshot_id}))
            total += int(s.summary.get("added-records", data.num_rows))
    return Acquired(payloads=payloads, new_position=head.snapshot_id, control_total=total)


def parse(ctx, payload_name: str, data: bytes) -> Parsed:
    return Parsed(records=pq.read_table(io.BytesIO(data)).to_pylist())
