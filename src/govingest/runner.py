"""The standard path (Section 7.1): steps 1 to 12 for every pattern. Only step 2 changes between patterns."""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

from . import adapters, catalogue, landing, metrics, policy, protect, quarantine, reconcile, secrets, trusted
from .evidence import Recorder
from .position import PositionStore
from .spec import Pipeline
from .validate import validate
from .platform import Platform, uuid7, utcnow


class SimulatedCrash(Exception):
    """Test hook: stop the process after a step without cleanup (common acceptance tests)."""


class RunBlocked(Exception):
    pass


@dataclass
class Ctx:
    pipeline: Pipeline
    plat: Platform
    position: object
    run_id: str

    def secret(self, ref: str) -> str:
        return secrets.resolve(ref, self.plat.secrets_dir)


def _key_hold(store: PositionStore, p: Pipeline, passed: list[dict], failed: list) -> tuple[list[dict], list]:
    """D14: when an event fails, hold later events for the same key until the data owner releases the key."""
    key = p.kit.get("partition_key")
    if not p.kit.get("key_hold") or not key:
        return passed, []
    order = p.target.get("order_field")
    already = store.held_keys(p.id)
    first_failure: dict[str, object] = {}
    for rec, _ in failed:
        k = rec.get(key)
        if k is not None:
            v = _order_key(rec.get(order))
            prev = first_failure.get(str(k))
            first_failure[str(k)] = v if prev is None or (v is not None and v < prev) else prev
    if first_failure:
        store.hold(p.id, set(first_failure))

    def is_held(r: dict) -> bool:
        k = str(r.get(key))
        if k in already:
            return True                                  # held in an earlier run: wait for the data owner
        if k not in first_failure:
            return False
        limit = first_failure[k]
        return limit is None or r.get(order) is None or _order_key(r.get(order)) > limit   # only after the failure
    keep = [r for r in passed if not is_held(r)]
    held = [(r, [f"key_hold:{key}={r.get(key)}"]) for r in passed if is_held(r)]
    return keep, held


def _order_key(v):
    """Comparable form of an order field value. Failed records keep the source string; passed records hold the
    converted value. Both become a UTC datetime when they are timestamps."""
    import datetime as dt
    if isinstance(v, dt.datetime):
        return v if v.tzinfo else v.replace(tzinfo=dt.timezone.utc)
    if isinstance(v, str):
        try:
            d = dt.datetime.fromisoformat(v.replace("Z", "+00:00"))
            return d if d.tzinfo else d.replace(tzinfo=dt.timezone.utc)
        except ValueError:
            return v
    return v


def release_key(plat: Platform, pipeline_id: str, value: str) -> list[str]:
    return PositionStore(plat.position_dsn).release(pipeline_id, value)


def _drop_none(d: dict) -> dict:
    """Rego treats null as a defined value. Omit absent attributes instead."""
    return {k: v for k, v in d.items() if v is not None}


def run(spec_path: str, plat: Platform | None = None, crash_after: int | None = None) -> dict:
    plat = plat or Platform.from_env()
    p = Pipeline.load(spec_path)                                                 # step 1: trigger
    run_id = uuid7()
    rec = {"run_id": run_id, "pipeline_id": p.id, "pattern_id": p.pattern, "contract_id": p.contract.id,
           "contract_version": p.contract.version, "start_time": utcnow(), "status": "running"}
    ev = Recorder(plat)
    start_key = ""
    try:
        start_key = ev.start(run_id, p.id, p.spec["owner"])
    except Exception:
        pass
    store = PositionStore(plat.position_dsn)
    pos, version = store.get(p.id)
    rec["position_start"] = pos if not isinstance(pos, dict) else f"manifest:{len(pos)} objects"
    ctx = Ctx(p, plat, pos, run_id)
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
        landed = [landing.land(plat, p.spec["source"]["source_id"], p.id, run_id, pl.name, pl.data, pl.meta)
                  for pl in acq.payloads]                                         # step 4
        rec["landing_uris"] = [l.uri for l in landed]
        rec["payload_hashes"] = [f"sha256:{l.sha256}" for l in landed]
        records, deletes, control = [], [], acq.control_total
        for l in landed:
            parsed = adapter.parse(ctx, l.name, landing.read(plat, l))
            records += parsed.records
            deletes += parsed.delete_keys
            if parsed.control_total is not None:
                control = (control or 0) + parsed.control_total
        result = validate(records, p.contract)                                   # step 5
        if result.payload_errors:
            quarantine.put_payload(plat, p.id, run_id, rec["landing_uris"], result.payload_errors)
            raise RunBlocked("; ".join(result.payload_errors))
        passed, held = _key_hold(store, p, result.passed, result.failed)
        failed = result.failed + held
        q_counts = quarantine.put_records(plat, p.id, run_id, failed) if failed else {}
        rec.update(count_received=result.received, count_passed=len(passed), count_quarantined=len(failed),
                   quarantine_reasons=q_counts)
        actions = protect.decide(p.contract, plat.region, plat.opa_url)      # step 6
        key = ctx.secret("prod/platform/tokenisation-key").encode()
        protected = protect.apply(passed, actions, key)
        if acq.keyset is not None or acq.full_compare:                           # key comparison deletes
            src_keys = set(acq.keyset) if acq.keyset is not None else {tuple(r[k] for k in p.contract.keys) for r in passed}
            t = trusted.load_or_create(plat, p.contract, p.target["table"])
            current = {tuple(r[k] for k in p.contract.keys) for r in t.scan(selected_fields=tuple(p.contract.keys)).to_arrow().to_pylist()}
            deletes += sorted(current - src_keys)
        staged = trusted.stage(plat, p.contract, p.target["table"], run_id, protected, deletes,
                               p.target.get("order_field"), {"govingest.pipeline_id": p.id})  # step 7
        rec.update(audit_snapshot_id=staged.audit_snapshot, rows_upserted=staged.rows_upserted, rows_deleted=staged.rows_deleted)
        if crash_after == 7:
            raise SimulatedCrash(7)
        audit = trusted.read_branch(plat, staged)
        rec_result = reconcile.check(control, p.spec["controls"]["tolerance"], result.received, len(passed),
                                     len(failed), audit, p.contract.keys)          # step 8
        rec["reconciliation"] = rec_result
        start_exists = bool(start_key) and plat.evidence.exists(start_key)
        landing_verified = sum(1 for l in landed if plat.landing.exists(l.key))
        facts = {
            "pipeline": {**{k: p.spec.get(k) for k in ("pipeline_id", "pattern_id", "owner", "cost_centre", "regions")},
                        "region": plat.region},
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
            "lineage": {"start_emitted": start_exists, "landing_uris": landing_verified},
        }
        decision, decision_id = policy.decide("data.ingest.publish.decision", facts, plat.opa_url)   # step 9
        if decision_id is None:                       # CLI evaluation: no OPA decision log, so hash the decision
            decision_id = hashlib.sha256(json.dumps([facts, decision], sort_keys=True, default=str).encode()).hexdigest()[:32]
        rec.update(policy_decision_id=decision_id, criterion_results=decision["criteria"])
        if not decision["allow"]:
            raise RunBlocked("publish denied: " + "; ".join(decision["deny"]))
        snapshot = trusted.publish(plat, staged)                                   # step 10
        rec["main_snapshot_id"] = snapshot
        if crash_after == 10:
            raise SimulatedCrash(10)
        store.compare_and_set(p.id, version, acq.new_position)                   # step 11
        rec["position_end"] = acq.new_position if not isinstance(acq.new_position, dict) else f"manifest:{len(acq.new_position)} objects"
        table_location = trusted.catalog(plat).load_table(trusted.ident(p.target["table"])).location()
        catalogue.register(plat, p, snapshot, run_id, table_location)            # step 12
        ev.complete(run_id, p.id, p.contract, plat.landing.uri(f"{p.spec['source']['source_id']}/{p.id}"), p.target["table"],
                    result.assertions, staged.rows_upserted, decision["criteria"], decision_id)
        rec.update(status="published", end_time=utcnow())
        rec["evidence_hash"] = ev.record(rec)
        metrics.record(run_id, p.id, {"records_received": result.received, "records_quarantined": len(failed),
                                      "validity_rate": round(len(passed) / max(result.received, 1), 4)})
        metrics.flush()
        return rec
    except SimulatedCrash:
        raise                                                                     # a crash does no cleanup
    except Exception as e:
        trusted.discard(plat, staged)
        ev.fail(run_id, p.id, f"{type(e).__name__}: {e}")
        rec.update(status="failed", error=f"{type(e).__name__}: {e}", end_time=utcnow())
        rec["evidence_hash"] = ev.record(rec)
        metrics.record(run_id, p.id, {"run_failed": 1})
        metrics.flush()
        return rec
