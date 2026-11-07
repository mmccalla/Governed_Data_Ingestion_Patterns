"""Run the mock CRM API on a fixed port with 1,203 seed accounts (demo only)."""
import datetime as dt
import sys
import time

from sim.crm_api import CrmState, make_server

st = CrmState()
base = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=2)
for i in range(1203):
    st.upsert(f"A{i:05d}", full_name=f"Customer {i}", email=f"c{i}@example.org", marketing_consent=i % 2 == 0,
              status="active", updated_at=(base + dt.timedelta(seconds=i)).isoformat())
srv = make_server(st, int(sys.argv[1]) if len(sys.argv) > 1 else 18080)
print("mock CRM on", srv.server_address, flush=True)
srv.serve_forever()
