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


def put_key_hold(plat: Platform, pipeline_id: str, run_id: str, held: list[tuple[dict, list[str]]]) -> None:
    """Write held records apart from validation quarantine so replay can read them in order."""
    if not held:
        return
    body = "\n".join(json.dumps({"record": rec, "reasons": reasons}, default=str) for rec, reasons in held) + "\n"
    plat.quarantine.create(f"key_hold/{pipeline_id}/{run_id}/key_hold.jsonl", body.encode())


def list_key_hold(plat: Platform, pipeline_id: str, key_field: str, key_value: str) -> list[dict]:
    records = []
    prefix = f"key_hold/{pipeline_id}/"
    for obj in plat.quarantine.list(prefix):
        if not obj.endswith("key_hold.jsonl"):
            continue
        for line in plat.quarantine.get(obj).decode().splitlines():
            item = json.loads(line)
            rec = item.get("record", item)
            if str(rec.get(key_field)) == str(key_value):
                records.append(rec)
    return records


def delete_key_hold(plat: Platform, pipeline_id: str, key_field: str, key_value: str) -> None:
    prefix = f"key_hold/{pipeline_id}/"
    for obj in plat.quarantine.list(prefix):
        if not obj.endswith("key_hold.jsonl"):
            continue
        kept = []
        for line in plat.quarantine.get(obj).decode().splitlines():
            item = json.loads(line)
            rec = item.get("record", item)
            if str(rec.get(key_field)) != str(key_value):
                kept.append(line)
        if kept:
            plat.quarantine.put(obj, ("\n".join(kept) + "\n").encode())
        else:
            plat.quarantine.delete(obj)


def has_key_hold(plat: Platform, pipeline_id: str, key_field: str, key_value: str) -> bool:
    return bool(list_key_hold(plat, pipeline_id, key_field, key_value))


def put_payload(plat: Platform, pipeline_id: str, run_id: str, landing_uris: list[str], reasons: list[str],
                name: str = "payload") -> None:
    plat.quarantine.create(f"{pipeline_id}/{run_id}/{name}.json",
                           json.dumps({"landing_uris": landing_uris, "reasons": reasons}, indent=2).encode())


def erase(plat: Platform, pipeline_id: str, keys: list[str], values: list[str]) -> int:
    """Remove the quarantined and held copies of one key. A failed record without a full key stays until the
    retention period of the zone ends."""
    removed = 0
    for prefix in (f"{pipeline_id}/", f"key_hold/{pipeline_id}/"):
        for obj in plat.quarantine.list(prefix):
            if not obj.endswith(".jsonl"):
                continue
            lines = plat.quarantine.get(obj).decode().splitlines()
            kept = [line for line in lines if [str(json.loads(line)["record"].get(k)) for k in keys] != values]
            if len(kept) == len(lines):
                continue
            removed += len(lines) - len(kept)
            if kept:
                plat.quarantine.put(obj, ("\n".join(kept) + "\n").encode())
            else:
                plat.quarantine.delete(obj)
    return removed
