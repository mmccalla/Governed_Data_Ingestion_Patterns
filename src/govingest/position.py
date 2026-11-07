"""SP2 Position Store with conditional writes (optimistic concurrency)."""
from __future__ import annotations

import json
import sqlite3

from .workspace import Workspace


class PositionConflict(Exception):
    pass


class PositionStore:
    def __init__(self, ws: Workspace):
        self.db = sqlite3.connect(ws.path("positions.db"))
        self.db.execute("create table if not exists position (pipeline_id text primary key, value text, version integer)")
        self.db.commit()

    def get(self, pipeline_id: str) -> tuple[object, int]:
        row = self.db.execute("select value, version from position where pipeline_id = ?", (pipeline_id,)).fetchone()
        return (json.loads(row[0]), row[1]) if row else (None, 0)

    def compare_and_set(self, pipeline_id: str, expected_version: int, value: object) -> int:
        """Write only if the stored version is still the expected version (Section 9.3, step B12)."""
        payload = json.dumps(value, default=str)
        with self.db:
            if expected_version == 0:
                try:
                    self.db.execute("insert into position values (?, ?, 1)", (pipeline_id, payload))
                except sqlite3.IntegrityError as e:
                    raise PositionConflict(pipeline_id) from e
                return 1
            cur = self.db.execute(
                "update position set value = ?, version = version + 1 where pipeline_id = ? and version = ?",
                (payload, pipeline_id, expected_version),
            )
            if cur.rowcount != 1:
                raise PositionConflict(pipeline_id)
        return expected_version + 1
