"""Print one line for each run record and each catalogue entry."""
import json

from govingest import trusted
from govingest.workspace import Workspace

ws = Workspace.from_env()
print(f"{'pipeline':20} {'status':10} {'recv':>5} {'pass':>5} {'quar':>5}  trust criteria")
for line in (ws.evidence / "records.jsonl").read_text().splitlines():
    r = json.loads(line)["record"]
    crit = "".join("P" if v == "pass" else "F" for _, v in sorted(r.get("criterion_results", {}).items()))
    print(f"{r['pipeline_id']:20} {r['status']:10} {r.get('count_received', 0):>5} {r.get('count_passed', 0):>5} "
          f"{r.get('count_quarantined', 0):>5}  {crit}")
print()
cat = trusted.catalog(ws)
for f in sorted((ws.catalogue / "entries").glob("*.json")):
    e = json.loads(f.read_text())
    rows = cat.load_table(trusted.ident(f.stem)).scan().to_arrow().num_rows
    print(f"{f.stem:34} rows={rows:<5} product={e.get('product_id')} contract={e.get('contract_id')} {e.get('contract_version')}")
