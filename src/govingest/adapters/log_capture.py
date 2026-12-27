"""AQ4 Log Capture Adapter (pattern P4): read Debezium change events from the Kafka topic.

Debezium (Kafka Connect, PostgreSQL connector with pgoutput) writes the events: snapshot op 'r', then 'c',
'u' and 'd'. A delete also gives a tombstone (null value), which the adapter ignores. govingest assemble
writes the connector configuration from the pipeline specification.

The log gives the order. Between batches, the Kafka position moves forward only. Inside one batch,
(lsn, txId, line_index) gives the order. The source clock (updated_at) does not decide the order."""
from __future__ import annotations

import datetime as dt
import json

from ..buffer import Topic, offset_count
from . import Acquired, Parsed, Payload, split_skipped


def acquire(ctx) -> Acquired:
    topic = Topic(ctx.plat.kafka, ctx.plat.topic(ctx.pipeline.kit["topic"]))
    rows, new_pos = topic.read(ctx.position, ctx.pipeline.kit.get("max_batch_events", 100_000))
    rows, skipped = split_skipped(rows, ctx.skip)
    changes = [r for r in rows if _change(r)]
    total = offset_count(topic.start_offsets, new_pos) - (len(rows) - len(changes))
    rows = changes
    if not rows:
        return Acquired(payloads=[], new_position=new_pos, control_total=total, skipped=skipped)
    last = rows[-1]["value"].get("payload", rows[-1]["value"])
    wrapped = [{"partition": r["partition"], "offset": r["offset"], "value": r["value"]} for r in rows]
    data = "\n".join(json.dumps(item) for item in wrapped).encode()
    return Acquired(payloads=[Payload(name=f"changes-{_span(ctx.position, new_pos)}.jsonl", data=data,
                                      meta={"offsets_from": ctx.position or {}, "offsets_to": new_pos,
                                            "last_lsn": last["source"].get("lsn")})],
                    new_position=new_pos, control_total=total, skipped=skipped, log_ordered=True)


def _change(row: dict) -> bool:
    """False for a tombstone and for a heartbeat. These are the only messages that the adapter can ignore."""
    if row["value"] is None:
        return False
    payload = row["value"].get("payload", row["value"]) if isinstance(row["value"], dict) else {}
    if not payload or "op" not in payload:
        raise ValueError(f"{row['partition']}:{row['offset']} is not a change event")
    return (payload.get("source") or {}).get("table") != "govingest_heartbeat"


def _span(old, new) -> str:
    return "_".join(f"p{p}-{(old or {}).get(p, 0)}-{o}" for p, o in sorted(new.items()))


def _seq(src: dict, line_index: int) -> tuple[int, int, int]:
    lsn = src.get("lsn")
    tx_id = src.get("txId")
    return (int(lsn) if lsn is not None else -1, int(tx_id) if tx_id is not None else -1, line_index)


def _ts_ms(value) -> dt.datetime | None:
    if value is None:
        return None
    return dt.datetime.fromtimestamp(int(value) / 1000, tz=dt.timezone.utc)


def parse(ctx, payload_name: str, data: bytes) -> Parsed:
    method = ctx.pipeline.target["delete_method"]
    keys = ctx.pipeline.contract.keys
    order_field = ctx.pipeline.target.get("order_field")
    records, deletes, delete_orders, delete_seqs = [], [], {}, {}
    for line_index, line in enumerate(data.decode().splitlines()):
        msg = json.loads(line)
        at = None
        if isinstance(msg, dict) and "value" in msg and "op" not in msg:
            at, msg = f"{msg.get('partition')}:{msg.get('offset')}", msg["value"]
        p = msg.get("payload", msg)          # schemas.enable=false gives the envelope directly
        op, src = p["op"], p["source"]
        if op == "t":
            raise ValueError(f"truncate at the source ({at}): the data owner must decide what happens to the "
                             "trusted table")
        seq = _seq(src, line_index)
        if op in ("c", "u", "r"):
            rec = {**p["after"], "deleted_at": None, "_seq": seq, "_at": at}
            records.append(rec)
        elif op == "d":
            if method == "soft_delete":
                rec = {**p["before"], "deleted_at": src["ts_ms"], "_seq": seq, "_at": at}
                if order_field == "updated_at":
                    rec["updated_at"] = _ts_ms(src["ts_ms"])
                records.append(rec)
            else:
                key = tuple(p["before"][k] for k in keys)
                deletes.append(key)
                delete_orders[key] = _ts_ms(src.get("ts_ms"))
                delete_seqs[key] = seq
    records.sort(key=lambda r: (r.get("_seq") or (-1, -1, 0)))
    return Parsed(records=records, delete_keys=deletes, delete_orders=delete_orders, delete_seqs=delete_seqs)
