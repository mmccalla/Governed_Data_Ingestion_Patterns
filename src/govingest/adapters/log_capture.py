"""AQ4 Log Capture Adapter (pattern P4): read Debezium change events from the buffer topic.

Debezium writes the events (snapshot op 'r', then 'c', 'u', 'd'). The assembler writes the
connector configuration from the pipeline specification (govingest assemble)."""
from __future__ import annotations

import json

from ..buffer import Topic
from . import Acquired, Parsed, Payload


def acquire(ctx) -> Acquired:
    topic = Topic(ctx.ws, ctx.pipeline.kit["topic"])
    start = ctx.position or 0
    rows = topic.read(start, ctx.pipeline.kit.get("max_batch_events", 100_000))
    if not rows:
        return Acquired(payloads=[], new_position=start, control_total=0)
    data = "\n".join(json.dumps(r[1]) for r in rows).encode()
    return Acquired(payloads=[Payload(name=f"changes-{rows[0][0]}-{rows[-1][0]}.jsonl", data=data,
                                      meta={"first_offset": rows[0][0], "last_offset": rows[-1][0],
                                            "last_lsn": rows[-1][1].get("payload", rows[-1][1])["source"].get("lsn")})],
                    new_position=rows[-1][0] + 1, control_total=len(rows))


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
