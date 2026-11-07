"""SP6 Quarantine Handler: keep failed items with reason codes for the data owner."""
from __future__ import annotations

import json
from collections import defaultdict

from .workspace import Workspace


def put_records(ws: Workspace, pipeline_id: str, run_id: str, failed: list[tuple[dict, list[str]]]) -> dict:
    by_reason = defaultdict(list)
    for rec, reasons in failed:
        by_reason[reasons[0].split(":")[0]].append({"record": rec, "reasons": reasons})
    counts = {}
    for reason, items in by_reason.items():
        path = ws.quarantine / pipeline_id / run_id / f"{reason}.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a") as fh:
            for i in items:
                fh.write(json.dumps(i, default=str) + "\n")
        counts[reason] = len(items)
    return counts


def put_payload(ws: Workspace, pipeline_id: str, run_id: str, landing_uris: list[str], reasons: list[str]) -> None:
    path = ws.quarantine / pipeline_id / run_id / "payload.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"landing_uris": landing_uris, "reasons": reasons}, indent=2))
