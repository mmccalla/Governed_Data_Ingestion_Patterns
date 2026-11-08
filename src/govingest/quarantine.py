"""SP6 Quarantine Handler: keep failed items with reason codes for the data owner."""
from __future__ import annotations

import json
from collections import defaultdict

from .platform import Platform


def put_records(plat: Platform, pipeline_id: str, run_id: str, failed: list[tuple[dict, list[str]]]) -> dict:
    by_reason = defaultdict(list)
    for rec, reasons in failed:
        by_reason[reasons[0].split(":")[0]].append({"record": rec, "reasons": reasons})
    for reason, items in by_reason.items():
        body = "\n".join(json.dumps(i, default=str) for i in items) + "\n"
        plat.quarantine.create(f"{pipeline_id}/{run_id}/{reason}.jsonl", body.encode())
    return {r: len(i) for r, i in by_reason.items()}


def put_payload(plat: Platform, pipeline_id: str, run_id: str, landing_uris: list[str], reasons: list[str]) -> None:
    plat.quarantine.create(f"{pipeline_id}/{run_id}/payload.json",
                           json.dumps({"landing_uris": landing_uris, "reasons": reasons}, indent=2).encode())
