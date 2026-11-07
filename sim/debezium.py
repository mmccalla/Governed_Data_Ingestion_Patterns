"""Debezium PostgreSQL connector output for pattern P4 (value.converter.schemas.enable=false).

The envelope has before, after, source (with lsn, txId, ts_ms) and op: r snapshot, c create, u update, d delete."""
from __future__ import annotations

import time

from govingest.buffer import Topic


class OrdersDb:
    def __init__(self, topic: Topic):
        self.topic, self.rows, self.lsn, self.tx = topic, {}, 1000, 500

    def _emit(self, op: str, before, after, snapshot: str = "false"):
        self.lsn += 8
        self.tx += 1
        ts = int(time.time() * 1000)
        self.topic.append({"before": before, "after": after, "op": op, "ts_ms": ts,
                           "source": {"connector": "postgresql", "db": "oms", "schema": "public", "table": "orders",
                                      "lsn": self.lsn, "txId": self.tx, "ts_ms": ts, "snapshot": snapshot}})

    def snapshot(self, rows: list[dict]):
        for r in rows:
            self.rows[r["order_id"]] = r
            self._emit("r", None, r, "true")

    def insert(self, r: dict):
        self.rows[r["order_id"]] = r
        self._emit("c", None, r)

    def update(self, order_id: int, **changes):
        before = dict(self.rows[order_id])
        after = {**before, **changes}
        self.rows[order_id] = after
        self._emit("u", before, after)

    def delete(self, order_id: int):
        before = self.rows.pop(order_id)
        self._emit("d", before, None)


def order(i: int, status: str = "placed", postcode: str = "SW1A 1AA") -> dict:
    return {"order_id": i, "store_id": 100 + i % 7, "status": status, "delivery_postcode": postcode,
            "total_amount": f"{10 + i:.2f}", "updated_at": "2026-11-07T09:00:00Z"}
