"""Per-key PostgreSQL WAL ordering across Kafka batches.

Kafka offsets do not deduplicate records a restarted producer emits at new offsets.
The reference guard suppresses strictly older per-key LSNs and identical same-LSN
replays; conflicting same-LSN records across batches need source transaction evidence.
A provider-verified source timeline/identity and connector restart test are still required.
"""
from __future__ import annotations

import json

from .protect import tokenise


def token_for_key(values: tuple, key: bytes) -> str:
    token = tokenise(key, json.dumps([str(v) for v in values]))
    if token is None:
        raise ValueError("CDC key identity missing")
    return token


def filter_changes(upserts: list[dict], deletes: list[tuple], delete_seqs: dict, keys: list[str], key: bytes,
                   prior: dict) -> tuple[list[dict], list[tuple], dict, int]:
    events: list[tuple[tuple, str, dict | tuple]] = [(tuple(r.get("_seq") or ()), "upsert", r) for r in upserts]
    events += [(tuple(delete_seqs.get(k) or ()), "delete", k) for k in deletes]
    if any(not seq or type(seq[0]) is not int or seq[0] < 0 for seq, _, _ in events):
        raise ValueError("T5: CDC source LSN missing or invalid")
    events.sort(key=lambda e: e[0])
    changed: dict = {}
    kept_upserts: list[dict] = []
    kept_deletes: list[tuple] = []
    stale = 0
    for seq, operation, row in events:
        values = tuple(row[k] for k in keys) if isinstance(row, dict) else row
        token = token_for_key(values, key)
        payload = {k: v for k, v in row.items() if not k.startswith("_")} if isinstance(row, dict) else values
        digest = tokenise(key, json.dumps([operation, payload], sort_keys=True, default=str))
        lsn = seq[0]
        old = changed.get(token, prior.get(token))
        if old and (lsn < old["lsn"] or (lsn == old["lsn"] and digest == old["digest"])):
            stale += 1
            continue
        if old and lsn == old["lsn"] and token not in changed:
            # A same-LSN update after a batch boundary has no stable intra-transaction order in the current envelope.
            raise ValueError("T5: ambiguous same-LSN CDC event across batches")
        changed[token] = {"lsn": lsn, "digest": digest}
        if isinstance(row, dict):
            kept_upserts.append(row)
        else:
            kept_deletes.append(row)
    return kept_upserts, kept_deletes, changed, stale
