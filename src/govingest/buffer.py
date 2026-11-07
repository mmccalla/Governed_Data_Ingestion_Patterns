"""SP1 Durable Buffer (local form). Production uses Kafka, Event Hubs or Pub/Sub (Section 6.6).

Each topic is an append-only log. A write returns only after fsync, so an acknowledgement after
append() is an acknowledgement after a durable write (D10). The offset is the line number."""
from __future__ import annotations

import fcntl
import json
import os

from .workspace import Workspace


class Topic:
    def __init__(self, ws: Workspace, name: str):
        self.path = ws.buffer / f"{name}.log"
        self.path.touch(exist_ok=True)

    def append(self, record: dict) -> int:
        with self.path.open("a") as fh:
            fcntl.flock(fh, fcntl.LOCK_EX)
            fh.write(json.dumps(record, separators=(",", ":")) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
            fcntl.flock(fh, fcntl.LOCK_UN)
        return self.end_offset() - 1

    def end_offset(self) -> int:
        with self.path.open() as fh:
            return sum(1 for _ in fh)

    def read(self, from_offset: int, max_records: int = 100_000) -> list[tuple[int, dict]]:
        out = []
        with self.path.open() as fh:
            for i, line in enumerate(fh):
                if i < from_offset:
                    continue
                if len(out) >= max_records:
                    break
                out.append((i, json.loads(line)))
        return out
