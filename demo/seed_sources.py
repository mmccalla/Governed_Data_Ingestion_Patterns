"""Demo only: put realistic source data in place for the five patterns (stands in for the real source systems)."""
import datetime as dt
import os
import sys
from pathlib import Path

from govingest.buffer import Topic
from govingest.workspace import Workspace
from sim import partner, suppliers, webhooks
from sim.debezium import OrdersDb, order

ws, src = Workspace.from_env(), Path(os.environ["GOVINGEST_SOURCES"])
receiver_url = sys.argv[1]

# P1: two suppliers drop nightly price files with control files
suppliers.write_file(src / "suppliers", "SUP001", "2026-11-08", suppliers.rows("SUP001", "2026-11-08", 250))
suppliers.write_file(src / "suppliers", "SUP002", "2026-11-08", suppliers.rows("SUP002", "2026-11-08", 180))
# P3: the payment provider sends signed webhooks to the receiver (one duplicate delivery)
evs = [webhooks.event(f"evt_{i:04d}", f"ORD{i % 120:04d}", "payment.succeeded", "25.00", f"2026-11-07T09:{i % 60:02d}:00Z")
       for i in range(300)]
codes = [webhooks.send(receiver_url, "whsec-current", e) for e in evs + evs[:1]]
print("P3 webhook responses:", {c: codes.count(c) for c in set(codes)})
# P4: Debezium snapshot of 500 orders, then live changes
db = OrdersDb(Topic(ws, "ingest-oms-orders"))
db.snapshot([order(i) for i in range(1, 501)])
db.update(7, status="dispatched"); db.delete(9); db.insert(order(501, postcode="M1 1AE"))
# P5: the partner publishes one day of store sales to its Iceberg table
partner.table(src / "partner").append(partner.day_rows(dt.date(2026, 11, 6), 300))
print("sources seeded")
