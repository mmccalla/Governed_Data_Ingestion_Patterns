"""AQ4 Log Capture Adapter (pattern P4): read Debezium change events from the Kafka topic.

Debezium (Kafka Connect, PostgreSQL connector with pgoutput) writes the events: snapshot op 'r', then 'c',
'u' and 'd'. A delete also gives a tombstone (null value), which the adapter ignores. govingest assemble
writes the connector configuration from the pipeline specification."""
from __future__ import annotations

import json

from ..buffer import Topic
from . import Acquired, Parsed, Payload


def acquire(ctx) -> Acquired:
    topic = Topic(ctx.plat.kafka, ctx.plat.topic(ctx.pipeline.kit["topic"]))
    rows, new_pos = topic.read(ctx.position, ctx.pipeline.kit.get("max_batch_events", 100_000))
    rows = [r for r in rows if r["value"] is not None                                    # tombstones after deletes
            and "op" in r["value"].get("payload", r["value"])]                             # heartbeats are not changes
    if not rows:
        return Acquired(payloads=[], new_position=new_pos, control_total=0)
    last = rows[-1]["value"].get("payload", rows[-1]["value"])
    data = "\n".join(json.dumps(r["value"]) for r in rows).encode()
    return Acquired(payloads=[Payload(name=f"changes-{_span(ctx.position, new_pos)}.jsonl", data=data,
                                      meta={"offsets_from": ctx.position or {}, "offsets_to": new_pos,
                                            "last_lsn": last["source"].get("lsn")})],
                    new_position=new_pos, control_total=len(rows))


def _span(old, new) -> str:
    return "_".join(f"p{p}-{(old or {}).get(p, 0)}-{o}" for p, o in sorted(new.items()))


def parse(ctx, payload_name: str, data: bytes) -> Parsed:
    method = ctx.pipeline.target["delete_method"]
    keys = ctx.pipeline.contract.keys
    records, deletes = [], []
    for line in data.decode().splitlines():
        msg = json.loads(line)
        p = msg.get("payload", msg)          # schemas.enable=false gives the envelope directly
        op, src = p["op"], p["source"]
        if op in ("c", "u", "r"):
            records.append({**p["after"], "deleted_at": None})
        elif op == "d":
            if method == "soft_delete":
                records.append({**p["before"], "deleted_at": src["ts_ms"]})
            else:
                deletes.append(tuple(p["before"][k] for k in keys))
    return Parsed(records=records, delete_keys=deletes)
