"""AQ5 Table Snapshot Reader (pattern P5): read committed Iceberg snapshots after the last position.

Replace snapshots (compaction) do not change data, so the reader ignores them (Iceberg spec).
Overwrite or delete snapshots start a full compare (D13)."""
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


def acquire(ctx) -> Acquired:
    t = _source_table(ctx)
    last = ctx.position
    snaps = sorted(t.metadata.snapshots, key=lambda s: s.sequence_number)
    if last is not None:
        seq = next((s.sequence_number for s in snaps if s.snapshot_id == last), None)
        if seq is None:                                   # position expired at the provider (D13)
            cur = t.current_snapshot()
            return Acquired(payloads=[Payload("full-compare.parquet", _parquet(t.scan().to_arrow()),
                                              {"snapshot_id": cur.snapshot_id})],
                            new_position=cur.snapshot_id, control_total=int(cur.summary["total-records"]),
                            full_compare=True)
        snaps = [s for s in snaps if s.sequence_number > seq]
    if not snaps:
        return Acquired(payloads=[], new_position=last, control_total=0)
    ops = [s.summary.operation.value for s in snaps]
    head = snaps[-1]
    if any(o in ("overwrite", "delete") for o in ops):
        data = t.scan(snapshot_id=head.snapshot_id).to_arrow()
        return Acquired(payloads=[Payload("full-compare.parquet", _parquet(data),
                                         {"snapshot_id": head.snapshot_id, "ops": ops})],
                        new_position=head.snapshot_id, control_total=data.num_rows, full_compare=True)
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
