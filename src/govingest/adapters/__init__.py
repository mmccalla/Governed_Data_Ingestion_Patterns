"""Acquisition adapters AQ1 to AQ5. Only adapters know source protocols (Section 6.3, rule 2)."""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class Payload:
    name: str
    data: bytes
    meta: dict = field(default_factory=dict)


@dataclass
class Acquired:
    payloads: list[Payload]
    new_position: object
    control_total: int | None = None      # from the source, for SP8
    keyset: list[tuple] | None = None     # full source key set, for key comparison deletes
    full_compare: bool = False            # the payload is a full snapshot (D13)
    skipped: list[dict] = field(default_factory=list)     # messages that an operator skips (run --skip)
    log_ordered: bool = False             # the log gives the order, so the source clock must not decide it


@dataclass
class Parsed:
    records: list[dict]
    delete_keys: list[tuple] = field(default_factory=list)
    control_total: int | None = None
    invalid_records: list[tuple[dict, list[str]]] = field(default_factory=list)
    delete_orders: dict = field(default_factory=dict)  # key tuple -> event order value for stale-delete checks
    delete_seqs: dict = field(default_factory=dict)  # key tuple -> (lsn, txId, line_index)


def split_skipped(rows: list[dict], skip: list[str]) -> tuple[list[dict], list[dict]]:
    """Divide the Kafka records into the records to process and the records that the operator skips."""
    at = {f"{r['partition']}:{r['offset']}": r for r in rows}
    if absent := [s for s in skip if s not in at]:
        raise ValueError(f"{', '.join(absent)} is not in the next batch")
    return [r for k, r in at.items() if k not in skip], [{"at": s, "value": at[s]["value"]} for s in skip]


def get(adapter_id: str):
    from . import event_receiver, file_transfer, log_capture, request, table_snapshot
    return {"AQ1": file_transfer, "AQ2": request, "AQ3": event_receiver, "AQ4": log_capture, "AQ5":
        table_snapshot}[adapter_id]
