"""The standard path (Section 7.1): steps 1 to 12 for every pattern. Only step 2 changes between patterns."""
from __future__ import annotations

import csv
import datetime as dt
import hashlib
import json
import re
import zlib
from dataclasses import dataclass, field
from typing import Any

from . import adapters, catalogue, landing, metrics, policy, protect, quarantine, reconcile, secrets, trusted
from .evidence import Recorder
from .platform import REPO_ROOT, Platform, utcnow, uuid7
from .position import PositionStore
from .spec import Pipeline
from .validate import validate

PLATFORM_DATA = REPO_ROOT / "policies" / "data" / "platform" / "data.json"


class SimulatedCrash(Exception):
    """Test hook: stop the process after a step without cleanup (common acceptance tests)."""


class RunBlocked(Exception):
    pass


class HeldRecordsExist(Exception):
    """govingest release refuses to clear a hold while key_hold records remain."""


@dataclass
class Ctx:
    pipeline: Pipeline
    plat: Platform
    position: object
    run_id: str
    skip: list[str] = field(default_factory=list)

    def secret(self, ref: str) -> str:
        return secrets.resolve(ref, self.plat.secrets_dir)


def _key_hold(store: PositionStore, p: Pipeline, passed: list[dict], failed: list,
              bypass_held_key: str | None = None) -> tuple[list[dict], list, set[str]]:
    """D14: when an event fails, hold later events for the same key until the data owner releases the key.
    Holds are not written here. Step 11 writes them with the position."""
    key = p.kit.get("partition_key")
    if not p.kit.get("key_hold") or not key:
        return passed, [], set()
    order = p.target.get("order_field")
    already = store.held_keys(p.id)
    if bypass_held_key is not None:
        already = {k for k in already if k != str(bypass_held_key)}
    first_failure: dict[str, object] = {}
    for rec, _ in failed:
        k = rec.get(key)
        if k is not None:
            v = _order_key(rec.get(order))
            prev = first_failure.get(str(k))
            try:
                first_failure[str(k)] = v if prev is None or (v is not None and v < prev) else prev
            except TypeError:
                first_failure[str(k)] = None
    new_holds = set(first_failure)

    def is_held(r: dict) -> bool:
        k = str(r.get(key))
        if k in already:
            return True
        if k not in first_failure:
            return False
        limit = first_failure[k]
        try:
            current = _order_key(r.get(order))
            if limit is None or r.get(order) is None:
                return True
            return current >= limit
        except TypeError:
            return True
    keep = [r for r in passed if not is_held(r)]
    held = [(r, [f"key_hold:{key}={r.get(key)}"]) for r in passed if is_held(r)]
    return keep, held, new_holds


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


def release_key(plat: Platform, pipeline_id: str, value: str, force: bool = False,
                spec_path: str | None = None) -> list[str]:
    store = PositionStore(plat.position_dsn)
    key_field = "order_id"
    if spec_path:
        key_field = Pipeline.load(spec_path).kit.get("partition_key") or key_field
    else:
        from .platform import REPO_ROOT
        from .standards import load_yaml
        for path in (REPO_ROOT / "products").glob("*/*/*.pipeline.yaml"):
            spec = load_yaml(path)
            if spec.get("pipeline_id") == pipeline_id:
                key_field = spec.get("kit", {}).get("partition_key") or key_field
                break
    if not force and quarantine.has_key_hold(plat, pipeline_id, key_field, value):
        raise HeldRecordsExist(
            f"held records exist for {pipeline_id} key {value}. Run govingest replay or pass --force.")
    return store.release(pipeline_id, value)


def replay(spec_path: str, key_value: str, plat: Platform | None = None) -> dict:
    """Replay held records for one key. The pipeline lock keeps scheduled runs out until the replay ends."""
    plat = plat or Platform.from_env()
    p = Pipeline.load(spec_path)
    key_field = p.kit.get("partition_key")
    if not key_field:
        raise RunBlocked("replay needs kit.partition_key")
    store = PositionStore(plat.position_dsn)
    with store.pipeline_lock(p.id):
        records = quarantine.list_key_hold(plat, p.id, key_field, key_value)
        order = p.target.get("order_field")
        records.sort(key=lambda r: (_order_key(r.get(order)) is None, _order_key(r.get(order))))
        if not records:
            raise RunBlocked(f"no held records for key {key_value}")
        rec = _run(p, plat, bypass_held_key=key_value, replay_records=records)
        if "position_end" in rec:                  # the position moved and the hold is released
            quarantine.delete_key_hold(plat, p.id, key_field, key_value)
        return rec


def erase(spec_path: str, key: list, plat: Platform | None = None) -> dict:
    """GV3 erasure of one key: the trusted rows, the old snapshots and the quarantined copies. The evidence record
    holds a token, not the key. Landing copies cannot be deleted. They end with the retention period (D16)."""
    plat = plat or Platform.from_env()
    p = Pipeline.load(spec_path)
    if len(key) != len(p.contract.keys):
        raise RunBlocked(f"the key needs these parts: {', '.join(p.contract.keys)}")
    values = [str(v) for v in key]
    run_id = uuid7()
    token_key = Ctx(p, plat, None, run_id).secret("prod/platform/tokenisation-key").encode()
    rec: dict[str, Any] = {"run_id": run_id, "pipeline_id": p.id, "pattern_id": p.pattern, "contract_id": p.contract.id,
                           "contract_version": p.contract.version, "table": p.target["table"], "start_time": utcnow(),
                           "key_token": protect.tokenise(token_key, json.dumps(values))}
    ev = Recorder(plat)
    with PositionStore(plat.position_dsn).pipeline_lock(p.id):
        try:
            rec.update(trusted.erase(plat, p.contract, p.target["table"], [tuple(key)]))
            rec["quarantine_records_deleted"] = quarantine.erase(plat, p.id, p.contract.keys, values)
        except Exception as e:
            rec.update(status="erasure_failed", error=type(e).__name__, end_time=utcnow())  # a message can hold the key
            ev.record(rec)
            raise
        days = json.loads(PLATFORM_DATA.read_text())["landing_retention_days"]
        until = dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=days)
        rec.update(status="erased", landing_retention_ends=until.isoformat(), end_time=utcnow())
        rec["evidence_hash"] = ev.record(rec)
    return rec


def _check_skip(p: Pipeline, skip: list[str], reason: str) -> None:
    if p.pattern not in ("P3", "P4"):
        raise RunBlocked("skip is only for P3 and P4")
    if not reason.strip():
        raise RunBlocked("skip needs a reason, for example the ticket and the decision of the data owner")
    if wrong := [s for s in skip if not re.fullmatch(r"\d+:\d+", s)]:
        raise RunBlocked(f"use the form partition:offset, not {', '.join(wrong)}")


def _quarantine_skipped(plat: Platform, p: Pipeline, run_id: str, skipped: list[dict], reason: str) -> dict:
    if not skipped:
        return {}
    return quarantine.put_records(plat, p.id, run_id, [(s, ["skipped_by_operator", reason]) for s in skipped])


def _parse(p: Pipeline, plat: Platform, ctx: Ctx, adapter, landed: list, rec: dict) -> list:
    """Parse each landed payload. When the payloads are independent (P1 files), a bad payload goes to quarantine and
    the good payloads continue. When no payload is good, the run gives the usual failure."""
    if not getattr(adapter, "INDEPENDENT_PAYLOADS", False) or len(landed) < 2:
        return [adapter.parse(ctx, item.name, landing.read(plat, item)) for item in landed]
    good, bad = [], []
    for item in landed:
        try:
            parsed = adapter.parse(ctx, item.name, landing.read(plat, item))
            problem = _payload_problem(p, parsed)
        except (ValueError, OSError, EOFError, csv.Error, zlib.error) as e:
            parsed, problem = None, f"not readable: {type(e).__name__}: {e}"
        if problem:
            bad.append((item, problem))
        else:
            good.append(parsed)
    if not good:
        raise RunBlocked("no payload is good: " + "; ".join(f"{item.name}: {why}" for item, why in bad))
    for n, (item, why) in enumerate(bad):
        quarantine.put_payload(plat, p.id, ctx.run_id, [item.uri], [why], name=f"payload-{n}")
    if bad:
        rec["payloads_quarantined"] = [{"name": item.name, "landing_uri": item.uri, "reason": why}
                                       for item, why in bad]
    return good


def _payload_problem(p: Pipeline, parsed) -> str | None:
    """The checks of T1 and T5 that one payload can fail alone."""
    if parsed.control_total is None:
        return "no control total"
    if abs(parsed.control_total - len(parsed.records)) > p.spec["controls"]["tolerance"]:
        return f"control total {parsed.control_total}, received {len(parsed.records)}"
    result = validate(parsed.records, p.contract)
    if result.payload_errors:
        return "; ".join(result.payload_errors)
    if len(result.passed) < p.spec["slo"]["validity_pass_rate"] * result.received:
        return f"{len(result.failed)} of {result.received} records are not valid"
    failed = [a["assertion"] for a in result.assertions
              if a["scope"] == "table" and not a["success"] and a.get("severity", "error") == "error"]
    return f"table rules failed: {', '.join(failed)}" if failed else None


def _drop_none(d: dict) -> dict:
    """Rego treats null as a defined value. Omit absent attributes instead."""
    return {k: v for k, v in d.items() if v is not None}


def run(spec_path: str, plat: Platform | None = None, crash_after: int | None = None,
        skip: list[str] | None = None, reason: str = "") -> dict:
    """One run at a time for each pipeline: a run waits while a replay or a different run holds the lock.
    skip names the Kafka messages (partition:offset) that an operator does not want to process, with the reason."""
    plat = plat or Platform.from_env()
    p = Pipeline.load(spec_path)
    with PositionStore(plat.position_dsn).pipeline_lock(p.id):
        return _run(p, plat, crash_after, skip=skip, skip_reason=reason)


def _run(p: Pipeline, plat: Platform, crash_after: int | None = None, bypass_held_key: str | None = None,
         replay_records: list[dict] | None = None, skip: list[str] | None = None, skip_reason: str = "") -> dict:
    run_id = uuid7()
    rec: dict[str, Any] = {"run_id": run_id, "pipeline_id": p.id, "pattern_id": p.pattern, "contract_id": p.contract.id,
                           "contract_version": p.contract.version, "start_time": utcnow(), "status": "running"}
    ev = Recorder(plat)
    start_key = ""
    try:
        start_key = ev.start(run_id, p.id, p.spec["owner"])
    except Exception:  # nosec B110
        start_key = ""
    store = PositionStore(plat.position_dsn)
    pos, version = store.get(p.id)
    rec["position_start"] = pos if not isinstance(pos, dict) else f"manifest:{len(pos)} objects"
    ctx = Ctx(p, plat, pos, run_id, skip or [])
    adapter = adapters.get(p.spec["source"]["adapter"])
    staged = None
    published = False
    snapshot = None
    try:
        if skip:
            _check_skip(p, skip, skip_reason)
            rec.update(skipped=skip, skip_reason=skip_reason)
        if replay_records is not None:
            payload = adapters.Payload(name=f"replay-{bypass_held_key}.jsonl",
                                       data=("\n".join(json.dumps(r, default=str) for r in replay_records)).encode())
            acq = adapters.Acquired(payloads=[payload], new_position=pos, control_total=len(replay_records))
        else:
            acq = adapter.acquire(ctx)
        if not acq.payloads:
            if (acq.control_total or 0) != len(acq.skipped):
                raise RunBlocked(f"the source has {acq.control_total} records but the reader gave none")
            _quarantine_skipped(plat, p, run_id, acq.skipped, skip_reason)
            if acq.new_position != pos:
                store.compare_and_set(p.id, version, acq.new_position)
            rec.update(status="no_new_data", end_time=utcnow())
            ev.complete_without_data(run_id, p.id)
            ev.record(rec)
            return rec
        landed = [landing.land(plat, p.spec["source"]["source_id"], p.id, run_id, pl.name, pl.data, pl.meta)
                  for pl in acq.payloads]
        rec["landing_uris"] = [item.uri for item in landed]
        rec["payload_hashes"] = [f"sha256:{item.sha256}" for item in landed]
        records: list[dict] = []
        deletes: list[tuple] = []
        parse_invalid: list[tuple[dict, list[str]]] = []
        delete_orders: dict = {}
        delete_seqs: dict = {}
        control = acq.control_total
        file_totals: list[int | None] = []
        if replay_records is not None:
            records = list(replay_records)
        else:
            for parsed in _parse(p, plat, ctx, adapter, landed, rec):
                records += parsed.records
                deletes += parsed.delete_keys
                parse_invalid += parsed.invalid_records
                delete_orders.update(parsed.delete_orders)
                delete_seqs.update(parsed.delete_seqs)
                file_totals.append(parsed.control_total)
            if control is None and None not in file_totals:      # each payload must bring its own total
                control = sum(t for t in file_totals if t is not None)
        result = validate(records, p.contract)
        if result.payload_errors:
            quarantine.put_payload(plat, p.id, run_id, rec["landing_uris"], result.payload_errors)
            raise RunBlocked("; ".join(result.payload_errors))
        failed_all = list(result.failed) + list(parse_invalid)
        passed, held, new_holds = _key_hold(store, p, result.passed, failed_all, bypass_held_key)
        failed = failed_all + held
        q_counts = quarantine.put_records(plat, p.id, run_id, failed_all) if failed_all else {}
        q_counts.update(_quarantine_skipped(plat, p, run_id, acq.skipped, skip_reason))
        if held:
            q_counts["key_hold"] = q_counts.get("key_hold", 0) + len(held)
        n_deletes = len(deletes)                   # delete events of the source. Key comparison adds more later.
        total_received = result.received + len(parse_invalid) + n_deletes + len(acq.skipped)
        count_passed = len(passed) + n_deletes
        count_quarantined = len(failed) + len(acq.skipped)
        rec.update(count_received=total_received, count_passed=count_passed, count_quarantined=count_quarantined,
                   quarantine_reasons=q_counts)
        actions = protect.decide(p.contract, plat.region, plat.opa_url)
        key = ctx.secret("prod/platform/tokenisation-key").encode()
        protected = protect.apply(passed, actions, key)
        compared_deletes = delete_limit = 0
        if acq.keyset is not None or acq.full_compare:
            if acq.keyset is not None:
                src_keys = set(acq.keyset)
            else:
                src_keys = {tuple(r[k] for k in p.contract.keys) for r in passed}
                src_keys |= {tuple(r[k] for k in p.contract.keys) for r, _ in result.failed}
            t = trusted.load_or_create(plat, p.contract, p.target["table"])
            current = {tuple(r[k] for k in p.contract.keys)
                       for r in t.scan(selected_fields=tuple(p.contract.keys)).to_arrow().to_pylist()}
            missing = sorted(current - src_keys)
            deletes += missing
            compared_deletes = len(missing)
            delete_limit = reconcile.delete_limit(len(current), p.spec["controls"].get("max_delete_fraction", 0))
        staged = trusted.stage(plat, p.contract, p.target["table"], run_id, protected, deletes,
                               None if acq.log_ordered else p.target.get("order_field"),
                               {"govingest.pipeline_id": p.id},
                               delete_orders=delete_orders, delete_seqs=delete_seqs)
        rec.update(audit_snapshot_id=staged.audit_snapshot, rows_upserted=staged.rows_upserted,
                   rows_deleted=staged.rows_deleted)
        if staged.columns_added:
            rec["columns_added"] = staged.columns_added
        if crash_after == 7:
            raise SimulatedCrash(7)
        audit = trusted.read_branch(plat, staged, p.contract.keys)
        rec_result = reconcile.check(control, p.spec["controls"]["tolerance"], total_received, count_passed,
                                     count_quarantined, audit, p.contract.keys, compared_deletes, delete_limit)
        rec["reconciliation"] = rec_result
        start_exists = bool(start_key) and plat.evidence.exists(start_key)
        landing_verified = sum(1 for landed_item in landed if plat.landing.exists(landed_item.key))
        facts = {
            "pipeline": {**{k: p.spec.get(k) for k in ("pipeline_id", "pattern_id", "owner", "cost_centre", "regions")},
                        "region": plat.region},
            "contract": {"id": p.contract.id, "version": p.contract.version, "owner": p.contract.owner(),
                         "retention_class": p.contract.retention_class},
            "product": {"id": p.product.get("id"), "output_port_contract_id": p.output_port().get("contractId")},
            "validation": {"payload_errors": result.payload_errors, "assertions": result.assertions,
                           "received": total_received - len(acq.skipped),
                           "passed": total_received - len(acq.skipped) - len(failed_all)},
            "slo": p.spec["slo"],
            "protection": {f.name: _drop_none({"classification": f.classification, "dpvCategory": f.dpv_category,
                                               "action": actions.get(f.name, "keep"),
                                               "legal_basis": f.custom.get("dpvLegalBasis")}) for f in
                                                   p.contract.fields},
            "reconciliation": rec_result,
            "lineage": {"start_emitted": start_exists, "landing_uris": landing_verified,
                        "landing_expected": len(acq.payloads)},
        }
        decision, decision_id = policy.decide("data.ingest.publish.decision", facts, plat.opa_url)
        if not isinstance(decision, dict):
            raise RunBlocked("publish decision is not an object")
        if decision_id is None:
            decision_id = hashlib.sha256(json.dumps([facts, decision], sort_keys=True,
                default=str).encode()).hexdigest()[:32]
        rec.update(policy_decision_id=decision_id, criterion_results=decision["criteria"])
        if not decision["allow"]:
            raise RunBlocked("publish denied: " + "; ".join(decision["deny"]))
        snapshot = trusted.publish(plat, staged)
        published = True
        rec["main_snapshot_id"] = snapshot
        if crash_after == 10:
            raise SimulatedCrash(10)
        try:
            quarantine.put_key_hold(plat, p.id, run_id, held)       # a run that does not publish reads them again
            store.compare_and_set_with_holds(p.id, version, acq.new_position, new_holds,
                                             release_key=bypass_held_key)
            rec["position_end"] = acq.new_position if not isinstance(acq.new_position, dict) else (
                f"manifest:{len(acq.new_position)} objects")
            table_location = trusted.catalog(plat).load_table(trusted.ident(p.target["table"])).location()
            catalogue.register(plat, p, snapshot, run_id, table_location)
            ev.complete(run_id, p.id, p.contract, plat.landing.uri(f"{p.spec['source']['source_id']}/{p.id}"),
                        p.target["table"], result.assertions, staged.rows_upserted, decision["criteria"], decision_id)
            rec.update(status="published", end_time=utcnow())
            rec["evidence_hash"] = ev.record(rec)
            metrics.record(p.id, {"records_received": total_received, "records_quarantined": len(failed),
                                  "validity_rate": round(1 - len(failed_all) / max(total_received, 1), 4)})
            metrics.flush()
            return rec
        except SimulatedCrash:
            raise
        except Exception as e:
            if published:
                rec.update(status="published_post_step_error", error=f"{type(e).__name__}: {e}",
                           main_snapshot_id=snapshot, end_time=utcnow())
                ev.complete(run_id, p.id, p.contract, plat.landing.uri(f"{p.spec['source']['source_id']}/{p.id}"),
                            p.target["table"], result.assertions, staged.rows_upserted, decision["criteria"],
                            decision_id, post_publish_error=rec["error"])
                rec["evidence_hash"] = ev.record(rec)
                metrics.record(p.id, {"run_failed": 1})
                metrics.flush()
                return rec
            raise
    except SimulatedCrash:
        raise
    except Exception as e:
        if published:
            rec.update(status="published_post_step_error", error=f"{type(e).__name__}: {e}",
                       main_snapshot_id=snapshot, end_time=utcnow())
            rec["evidence_hash"] = ev.record(rec)
            metrics.record(p.id, {"run_failed": 1})
            metrics.flush()
            return rec
        rec.update(status="failed", error=f"{type(e).__name__}: {e}", end_time=utcnow())
        rec["evidence_hash"] = ev.record(rec)      # first: a failure of the cleanup must not remove the evidence
        for step in (lambda: ev.fail(run_id, p.id, rec["error"]), lambda: trusted.discard(plat, staged)):
            try:
                step()
            except Exception as cleanup_error:
                rec.setdefault("cleanup_errors", []).append(f"{type(cleanup_error).__name__}: {cleanup_error}")
        metrics.record(p.id, {"run_failed": 1})
        metrics.flush()
        return rec
