"""The standard path (Section 7.1): steps 1 to 12 for every pattern. Only step 2 changes between patterns."""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

from . import adapters, catalogue, landing, policy, protect, quarantine, reconcile, secrets, trusted
from .evidence import Recorder
from .position import PositionStore
from .spec import Pipeline
from .validate import validate
from .workspace import Workspace, uuid7, utcnow


class SimulatedCrash(Exception):
    """Test hook: stop the process after a step without cleanup (common acceptance tests)."""


class RunBlocked(Exception):
    pass


@dataclass
class Ctx:
    pipeline: Pipeline
    ws: Workspace
    position: object
    run_id: str

    def secret(self, ref: str) -> str:
        return secrets.resolve(ref, self.ws)


def _key_hold(ws: Workspace, p: Pipeline, passed: list[dict], failed: list) -> tuple[list[dict], list]:
    """D14: when an event fails, hold later events for the same key until the data owner releases the key."""
    key = p.kit.get("partition_key")
    if not p.kit.get("key_hold") or not key:
        return passed, []
    store = ws.quarantine / p.id / "held_keys.json"
    held_keys = set(json.loads(store.read_text())) if store.exists() else set()
    held_keys |= {rec.get(key) for rec, _ in failed if rec.get(key) is not None}
    keep = [r for r in passed if r.get(key) not in held_keys]
    held = [(r, [f"key_hold:{key}={r.get(key)}"]) for r in passed if r.get(key) in held_keys]
    store.parent.mkdir(parents=True, exist_ok=True)
    store.write_text(json.dumps(sorted(held_keys)))
    return keep, held


def release_key(ws: Workspace, pipeline_id: str, value: str) -> list[str]:
    store = ws.quarantine / pipeline_id / "held_keys.json"
    keys = [k for k in json.loads(store.read_text()) if k != value] if store.exists() else []
    store.write_text(json.dumps(keys))
    return keys


def _drop_none(d: dict) -> dict:
    """Rego treats null as a defined value. Omit absent attributes instead."""
    return {k: v for k, v in d.items() if v is not None}


def _metric(ws: Workspace, run_id: str, name: str, value, labels: dict) -> None:
    # OP1 local form: one JSON line for each metric. trace_id is the run ID (D19). Production: OpenTelemetry.
    with (ws.evidence / "metrics.jsonl").open("a") as fh:
        fh.write(json.dumps({"ts": utcnow(), "trace_id": run_id.replace("-", ""), "name": name, "value": value, **labels}) + "\n")


def run(spec_path: str, ws: Workspace | None = None, crash_after: int | None = None) -> dict:
    ws = ws or Workspace.from_env()
    p = Pipeline.load(spec_path)                                                 # step 1: trigger
    run_id = uuid7()
    rec = {"run_id": run_id, "pipeline_id": p.id, "pattern_id": p.pattern, "contract_id": p.contract.id,
           "contract_version": p.contract.version, "start_time": utcnow(), "status": "running"}
    ev = Recorder(ws)
    ev.start(run_id, p.id, p.spec["owner"])
    store = PositionStore(ws)
    pos, version = store.get(p.id)
    rec["position_start"] = pos if not isinstance(pos, dict) else f"manifest:{len(pos)} objects"
    ctx = Ctx(p, ws, pos, run_id)
    adapter = adapters.get(p.spec["source"]["adapter"])
    staged = None
    try:
        acq = adapter.acquire(ctx)                                               # steps 2 and 3
        if not acq.payloads:
            if acq.new_position != pos:                  # for example only compaction snapshots: move past them
                store.compare_and_set(p.id, version, acq.new_position)
            rec.update(status="no_new_data", end_time=utcnow())
            ev.record(rec)
            return rec
        landed = [landing.land(ws, p.spec["source"]["source_id"], p.id, run_id, pl.name, pl.data, pl.meta)
                  for pl in acq.payloads]                                         # step 4
        rec["landing_uris"] = [l.uri for l in landed]
        rec["payload_hashes"] = [f"sha256:{l.sha256}" for l in landed]
        records, deletes, control = [], [], acq.control_total
        for l in landed:
            parsed = adapter.parse(ctx, l.name, landing.read(l))
            records += parsed.records
            deletes += parsed.delete_keys
            if parsed.control_total is not None:
                control = (control or 0) + parsed.control_total
        result = validate(records, p.contract)                                   # step 5
        if result.payload_errors:
            quarantine.put_payload(ws, p.id, run_id, rec["landing_uris"], result.payload_errors)
            raise RunBlocked("; ".join(result.payload_errors))
        passed, held = _key_hold(ws, p, result.passed, result.failed)
        failed = result.failed + held
        q_counts = quarantine.put_records(ws, p.id, run_id, failed) if failed else {}
        rec.update(count_received=result.received, count_passed=len(passed), count_quarantined=len(failed),
                   quarantine_reasons=q_counts)
        actions = protect.decide(p.contract, p.spec.get("region", "local"))      # step 6
        key = secrets.resolve("prod/platform/tokenisation-key", ws).encode()
        protected = protect.apply(passed, actions, key)
        if acq.keyset is not None or acq.full_compare:                           # key comparison deletes
            src_keys = set(acq.keyset) if acq.keyset is not None else {tuple(r[k] for k in p.contract.keys) for r in passed}
            t = trusted.load_or_create(ws, p.contract, p.target["table"])
            current = {tuple(r[k] for k in p.contract.keys) for r in t.scan(selected_fields=tuple(p.contract.keys)).to_arrow().to_pylist()}
            deletes += sorted(current - src_keys)
        staged = trusted.stage(ws, p.contract, p.target["table"], run_id, protected, deletes,
                               p.target.get("order_field"), {"govingest.pipeline_id": p.id})  # step 7
        rec.update(audit_snapshot_id=staged.audit_snapshot, rows_upserted=staged.rows_upserted, rows_deleted=staged.rows_deleted)
        if crash_after == 7:
            raise SimulatedCrash(7)
        audit = trusted.read_branch(ws, staged)
        rec_result = reconcile.check(control, p.spec["controls"]["tolerance"], result.received, len(passed),
                                     len(failed), audit, p.contract.keys)          # step 8
        rec["reconciliation"] = rec_result
        facts = {
            "pipeline": {k: p.spec.get(k) for k in ("pipeline_id", "pattern_id", "owner", "cost_centre", "region")},
            "contract": {"id": p.contract.id, "version": p.contract.version, "owner": p.contract.owner(),
                         "retention_class": p.contract.retention_class},
            "product": {"id": p.product.get("id"), "output_port_contract_id": p.output_port().get("contractId")},
            "validation": {"payload_errors": result.payload_errors, "assertions": result.assertions,
                           "received": result.received, "passed": len(passed)},
            "slo": p.spec["slo"],
            "protection": {f.name: _drop_none({"classification": f.classification, "dpvCategory": f.dpv_category,
                                               "action": actions.get(f.name, "keep"),
                                               "legal_basis": f.custom.get("dpvLegalBasis")}) for f in p.contract.fields},
            "reconciliation": rec_result,
            "lineage": {"start_emitted": True, "landing_uris": len(landed)},
        }
        decision = policy.evaluate("data.ingest.publish.decision", facts)        # step 9
        decision_id = hashlib.sha256(json.dumps([facts, decision], sort_keys=True, default=str).encode()).hexdigest()[:32]
        rec.update(policy_decision_id=decision_id, criterion_results=decision["criteria"])
        if not decision["allow"]:
            raise RunBlocked("publish denied: " + "; ".join(decision["deny"]))
        snapshot = trusted.publish(ws, staged)                                   # step 10
        rec["main_snapshot_id"] = snapshot
        if crash_after == 10:
            raise SimulatedCrash(10)
        store.compare_and_set(p.id, version, acq.new_position)                   # step 11
        rec["position_end"] = acq.new_position if not isinstance(acq.new_position, dict) else f"manifest:{len(acq.new_position)} objects"
        catalogue.register(ws, p, snapshot, run_id)                              # step 12
        ev.complete(run_id, p.id, p.contract, str(ws.landing / p.spec["source"]["source_id"] / p.id), p.target["table"],
                    result.assertions, staged.rows_upserted, decision["criteria"], decision_id)
        rec.update(status="published", end_time=utcnow())
        rec["evidence_hash"] = ev.record(rec)
        for name, value in (("records_received", result.received), ("records_quarantined", len(failed)),
                            ("validity_rate", round(len(passed) / max(result.received, 1), 4))):
            _metric(ws, run_id, name, value, {"pipeline_id": p.id})
        return rec
    except SimulatedCrash:
        raise                                                                     # a crash does no cleanup
    except Exception as e:
        trusted.discard(ws, staged)
        ev.fail(run_id, p.id, f"{type(e).__name__}: {e}")
        rec.update(status="failed", error=f"{type(e).__name__}: {e}", end_time=utcnow())
        rec["evidence_hash"] = ev.record(rec)
        _metric(ws, run_id, "run_failed", 1, {"pipeline_id": p.id})
        return rec
