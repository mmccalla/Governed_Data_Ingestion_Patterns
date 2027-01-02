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

from . import (
    adapters,
    catalogue,
    cdc_order,
    landing,
    metrics,
    policy,
    protect,
    quarantine,
    reconcile,
    residency,
    secrets,
    trusted,
)
from .evidence import Recorder
from .platform import REPO_ROOT, Platform, utcnow, uuid7
from .position import PositionStore
from .spec import Pipeline
from .validate import coerce, validate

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
    if spec_path:
        p = Pipeline.load(spec_path)
    else:
        from .standards import load_yaml
        paths = [path for path in (REPO_ROOT / "products").glob("*/*/*.pipeline.yaml")
                 if load_yaml(path).get("pipeline_id") == pipeline_id]
        if len(paths) != 1:
            raise RunBlocked("release requires exactly one approved pipeline specification")
        p = Pipeline.load(paths[0])
    if p.id != pipeline_id:
        raise RunBlocked("release pipeline does not match specification")
    residency.require(p, plat)
    store = PositionStore(plat.position_dsn)
    key_field = p.kit.get("partition_key") or "order_id"
    with store.pipeline_lock(pipeline_id):
        if store.erasure_work(pipeline_id) or store.pending_release(pipeline_id):
            raise RunBlocked("pending release must be reconciled before releasing a held key")
        if not force and quarantine.has_key_hold(plat, pipeline_id, key_field, value):
            raise HeldRecordsExist(
                f"held records exist for {pipeline_id} key {value}. Run govingest replay or pass --force.")
        return store.release(pipeline_id, value)


def replay(spec_path: str, key_value: str, plat: Platform | None = None) -> dict:
    """Replay held records for one key. The pipeline lock keeps scheduled runs out until the replay ends."""
    plat = plat or Platform.from_env()
    p = Pipeline.load(spec_path)
    residency.require(p, plat)
    key_field = p.kit.get("partition_key")
    if not key_field:
        raise RunBlocked("replay needs kit.partition_key")
    store = PositionStore(plat.position_dsn)
    with store.pipeline_lock(p.id):
        if store.erasure_work(p.id):
            raise RunBlocked("erasure pending")
        pending = store.pending_release(p.id)
        if pending and pending["release_key"] != key_value:
            raise RunBlocked("reconcile the existing pending release before replaying a different key")
        records = quarantine.list_key_hold(plat, p.id, key_field, key_value)
        order = p.target.get("order_field")
        records.sort(key=lambda r: (_order_key(r.get(order)) is None, _order_key(r.get(order))))
        if not records:
            raise RunBlocked(f"no held records for key {key_value}")
        rec = _run(p, plat, bypass_held_key=key_value, replay_records=records)
        return rec


def erase(spec_path: str, key: list, plat: Platform | None = None) -> dict:
    """GV3 erasure of one key: the trusted rows, the old snapshots and the quarantined copies. The evidence record
    holds a token, not the key. Landing copies cannot be deleted. They end with the retention period (D16)."""
    plat = plat or Platform.from_env()
    p = Pipeline.load(spec_path)
    residency.require(p, plat)
    if len(key) != len(p.contract.keys):
        raise RunBlocked(f"the key needs these parts: {', '.join(p.contract.keys)}")
    key = [coerce(p.contract.field(k), v) for k, v in zip(p.contract.keys, key)]
    if any(v is None for v in key):
        raise RunBlocked("erasure needs every non-null key part")
    values = [str(v) for v in key]
    run_id = uuid7()
    token_key = Ctx(p, plat, None, run_id).secret("prod/platform/tokenisation-key").encode()
    rec: dict[str, Any] = {"run_id": run_id, "pipeline_id": p.id, "pattern_id": p.pattern, "contract_id": p.contract.id,
                           "contract_version": p.contract.version, "table": p.target["table"], "start_time": utcnow(),
                           "key_token": protect.tokenise(token_key, json.dumps(values))}
    ev = Recorder(plat)
    store = PositionStore(plat.position_dsn)
    with store.pipeline_lock(p.id):
        work = store.erasure_work(p.id)
        if work and work["token"] != rec["key_token"]:
            raise RunBlocked("retry the incomplete erasure before starting another")
        try:
            if pending := store.pending_release(p.id):
                _abandon(p, plat, store, pending, "an erasure has priority")
        except Exception as e:
            rec["abandon_error"] = type(e).__name__        # the erasure continues, but it cannot restore the release
        release = store.last_data_release(p.id)
        store.suppress_and_revoke(p.id, rec["key_token"])
        work = {"token": rec["key_token"], "files": (work or {}).get("files", [])}
        try:
            if release and not trusted.holds_release(plat, p.target["table"], release["run_id"], release["snapshot"]):
                release, rec["release_not_restored_reason"] = None, "main is not the last released snapshot"
            rec.update(trusted.erase(plat, p.contract, p.target["table"], [tuple(key)],
                                     release["run_id"] if release else None, (store, p.id, work)))
            rec["quarantine_records_deleted"] = quarantine.erase(plat, p.id, p.contract.keys, values)
        except Exception as e:
            rec.update(status="erasure_failed", error=type(e).__name__, end_time=utcnow())  # a message can hold the key
            ev.record(rec)
            raise
        days = json.loads(PLATFORM_DATA.read_text())["landing_retention_days"]
        until = dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=days)
        rec.update(status="erasure_pending_retention", landing_retention_ends=until.isoformat(),
                   landing_retention_verified=False, backup_deletion_verified=False,
                   release_revoked=True, release_restored=False)
        if release and not release.get("policy_facts"):
            release, rec["release_not_restored_reason"] = None, "the last release has no policy input"
        if release and release["record"]["contract_sha256"] != p.contract.sha256():
            release, rec["release_not_restored_reason"] = None, "the contract changed after the last release"
        if release:
            work = {"token": rec["key_token"], "clean": True, "snapshot": rec["current_snapshot"],
                    "deleted": rec["rows_deleted"], "erasure": run_id}
            store.erasure_phase(p.id, work)
            restored = _restore_release(p, plat, store, release, rec["current_snapshot"], rec["rows_deleted"], run_id)
            rec.update(release_restored=restored["status"] == "published", restored_release_run_id=restored["run_id"])
        elif store.pending_release(p.id) is None:
            store.erasure_phase(p.id, None)
        rec["end_time"] = utcnow()
        rec["evidence_hash"] = ev.record(rec)
    return rec


def _restore_release(p: Pipeline, plat: Platform, store: PositionStore, release: dict, snapshot: int, deleted: int,
                     erasure_run_id: str) -> dict:
    """Release the table without the erased key, so that consumers do not wait for new source data (D30).

    The rows are a subset of an approved release. The record thus carries the decision of that release and names it.
    It does not claim a new decision. The position keeps its value. A crash leaves a pending release that the next
    run completes."""
    old, run_id = release["record"], uuid7()
    binding = residency.binding(p, plat)
    facts = release.get("policy_facts")
    if not facts:
        return {"status": "failed", "run_id": run_id, "error": "original policy input unavailable"}
    table = trusted.catalog(plat).load_table(trusted.ident(p.target["table"]))
    facts = {**facts, "erasure": {"snapshot": str(snapshot), "remaining": table.scan(snapshot_id=snapshot).count(),
                                   "carried_from": release["run_id"]}}
    try:
        receipts = _authorize(p, plat, facts)
    except Exception as exc:
        return {"status": "failed", "pipeline_id": p.id, "run_id": run_id, "error": _reason(exc)}
    decision = receipts["publish"]["result"]
    current_id = receipts["publish"]["decision_id"]
    carried = {k: old[k] for k in ("contract_id", "contract_version", "contract_sha256", "pattern_id",
                                   "policy_bundle_sha256", "policy_decision_id", "policy_decision_source",
                                   "policy_input_sha256", "policy_allow", "criterion_results") if k in old}
    position, version = store.get(p.id)
    rec = {**carried, "run_id": run_id, "pipeline_id": p.id, "start_time": utcnow(), "status": "running",
           "carried_from_run_id": old.get("carried_from_run_id", release["run_id"]), "erasure_run_id": erasure_run_id,
           "count_received": 0, "count_passed": 0, "count_quarantined": 0, "rows_upserted": 0, "rows_deleted": deleted}
    rec["restore_authorization"] = receipts
    rec["restore_input_sha256"] = policy.input_digest(facts)
    rec["restore_policy_bundle_sha256"] = policy.bundle_digest()
    rec["restore_decision_id"] = current_id or policy.input_digest(decision)
    Recorder(plat).start(run_id, p.id, p.spec["owner"])
    store.prepare_release(p.id, run_id, {
        "run_id": run_id, "binding": binding, "policy_facts": facts,
        "stream": release.get("stream"), "snapshot": snapshot, "base": snapshot, "branch": "",
        "version": version, "position": position, "holds": [], "cdc_heads": {}, "release_key": None, "record": rec,
        "assertions": [], "landing_prefix": release["landing_prefix"], "validity_rate": None})
    prepared = store.pending_release(p.id)
    if prepared is None or prepared["run_id"] != run_id:
        raise RunBlocked("durable release intent was not read back")
    return _finish_release(p, plat, store, prepared)


def _is_carried(intent: dict) -> bool:
    return "carried_from_run_id" in intent["record"]


def _abandon(p: Pipeline, plat: Platform, store: PositionStore, intent: dict, reason: str) -> None:
    """Remove a prepared candidate that must not become a release (D30). Consumers keep the last release, because
    this candidate was never committed. The position does not move, so the next run reads the same data again.
    Each step is safe to repeat. The evidence comes before the ledger, so a crash can repeat the record but not
    lose it."""
    if intent.get("kind") != "checkpoint":
        trusted.roll_back(plat, p.target["table"], intent["base"], intent["snapshot"], intent["branch"])
        for obj in plat.quarantine.list(f"key_hold/{p.id}/{intent['run_id']}/"):
            plat.quarantine.delete(obj)                          # the next run writes the held records again
    Recorder(plat).record({"run_id": uuid7(), "pipeline_id": p.id, "pattern_id": p.pattern,
                           "status": "release_abandoned", "abandoned_run_id": intent["run_id"], "reason": reason,
                           "end_time": utcnow()})
    store.revoke_pending(p.id, intent["run_id"])


def _reason(e: Exception) -> str:
    """The text of RunBlocked and PublishConflict is from this package, so it has no source data."""
    return f"{type(e).__name__}: {e}" if isinstance(e, (RunBlocked, trusted.PublishConflict)) else type(e).__name__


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


def _suppression_token(p: Pipeline, key: bytes, row: dict) -> str | None:
    try:
        values = [coerce(p.contract.field(k), row.get(k)) for k in p.contract.keys]
    except (ValueError, TypeError):
        return None
    if any(v is None for v in values):
        return None
    return protect.tokenise(key, json.dumps([str(v) for v in values]))


def _drop_none(d: dict) -> dict:
    """Rego treats null as a defined value. Omit absent attributes instead."""
    return {k: v for k, v in d.items() if v is not None}


def _residency_failure(p: Pipeline) -> dict:
    return {"pipeline_id": p.id, "status": "failed", "criterion_results": {"T7": "fail"},
            "error": "pre-acquisition residency admission denied; no unverified storage was accessed"}


def run(spec_path: str, plat: Platform | None = None, crash_after: int | None = None,
        skip: list[str] | None = None, reason: str = "") -> dict:
    """One run at a time for each pipeline: a run waits while a replay or a different run holds the lock.
    skip names the Kafka messages (partition:offset) that an operator does not want to process, with the reason."""
    plat = plat or Platform.from_env()
    p = Pipeline.load(spec_path)
    try:
        residency.require(p, plat)
    except residency.ResidencyDenied:
        return _residency_failure(p)
    with PositionStore(plat.position_dsn).pipeline_lock(p.id):
        return _run(p, plat, crash_after, skip=skip, skip_reason=reason)


def _finish_checkpoint(p: Pipeline, plat: Platform, store: PositionStore, intent: dict) -> dict:
    """The same recovery rule applies to no-data and approved skip-only checkpoints."""
    rec = dict(intent["record"])
    run_id = intent["run_id"]
    try:
        if intent["binding"] != residency.binding(p, plat):
            raise RunBlocked("prepared checkpoint binding changed")
        residency.require(p, plat)
        ev = Recorder(plat)
        complete_key = f"openlineage/{p.id}/{run_id}/COMPLETE.json"
        if not ev.verify_start(f"openlineage/{p.id}/{run_id}/START.json", run_id, p.id):
            raise RunBlocked("T6 failed: missing START for empty/skip-only run")
        if not plat.evidence.exists(complete_key):
            ev.complete_without_data(run_id, p.id)
        if not ev.verify_empty_complete(run_id, p.id):
            raise RunBlocked("T6 failed: missing or inconsistent empty/skip-only terminal event")
        rec.update(status="no_new_data", end_time=ev.terminal_time(run_id, p.id))
        evidence_hash = ev.record_once(rec)
        residency.observe(p, plat)
        if intent["binding"] != residency.binding(Pipeline.load(p.path), plat):
            raise RunBlocked("release binding changed at commit")
        store.compare_and_set_with_holds(p.id, intent["version"], intent["position"], set(),
                                         release_run_id=run_id)
        rec["evidence_hash"] = evidence_hash
        return rec
    except Exception as e:
        if store.is_release_committed(p.id, run_id):
            return rec
        rec.update(status="checkpoint_pending", error=_reason(e), end_time=utcnow())
        return rec


def _require_identity(plat: Platform, decision_id: str | None) -> None:
    if plat.opa_url and (not isinstance(decision_id, str) or not re.fullmatch(
            r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
            decision_id)):
        raise RunBlocked("T6 failed: OPA server decision identity missing or malformed")


def _authorize(p: Pipeline, plat: Platform, facts: dict) -> dict:
    protection: dict = {}
    actions = protect.decide(p.contract, plat.region, plat.opa_url, receipt=protection)
    if actions != {key: field["action"] for key, field in facts["protection"].items()}:
        raise RunBlocked("current protection differs from prepared data")
    value, decision_id = policy.decide("data.ingest.publish.decision", facts, plat.opa_url)
    decision = policy.require_publish_decision(value)
    _require_identity(plat, protection["decision_id"])
    _require_identity(plat, decision_id)
    if not decision["allow"]:
        raise RunBlocked("current policy denies release or lacks decision IDs")
    return {"protect": protection, "publish": {"decision_id": decision_id,
                                               "input_sha256": policy.input_digest(facts), "result": decision}}


def _finish_release(p: Pipeline, plat: Platform, store: PositionStore, intent: dict,
                    crash_after: int | None = None) -> dict:
    """Complete a prepared release, including recovery of the same run after a crash.

    The ledger is the governed pointer; Iceberg main is only a candidate for release.
    Consumer identities must be denied direct access to main independently.
    """
    rec = dict(intent["record"])
    run_id, snapshot = intent["run_id"], intent["snapshot"]
    try:
        if intent["binding"] != residency.binding(p, plat):
            raise RunBlocked("prepared release binding changed; reconciliation required")
        residency.require(p, plat)
        _authorize(p, plat, intent["policy_facts"])
        t = trusted.catalog(plat).load_table(trusted.ident(p.target["table"]))
        current = t.metadata.refs["main"].snapshot_id
        if current == intent["base"] and intent["branch"] in t.metadata.refs:
            if t.metadata.refs[intent["branch"]].snapshot_id != snapshot:
                raise RunBlocked("prepared audit branch differs from release intent")
            staged = trusted.Staged(p.target["table"], intent["branch"], intent["base"], snapshot,
                                    rec["rows_upserted"], rec["rows_deleted"])
            trusted.publish(plat, staged)
        elif current != snapshot:
            raise RunBlocked("main snapshot differs from prepared release; reconciliation required")
        if crash_after == 10:
            raise SimulatedCrash(10)
        rec["main_snapshot_id"] = snapshot
        t = trusted.catalog(plat).load_table(trusted.ident(p.target["table"]))
        if t.metadata.refs["main"].snapshot_id != snapshot:
            raise RunBlocked("candidate changed before release")
        catalogue.register(plat, p, snapshot, run_id, t.location())
        entry_bytes = plat.catalogue.get(f"releases/{p.target['table']}/{run_id}.json")
        entry = json.loads(entry_bytes)
        rec["catalogue_receipt_sha256"] = hashlib.sha256(entry_bytes).hexdigest()
        if (entry["current_snapshot_id"] != snapshot or entry["last_run_id"] != run_id
                or entry["contract_id"] != p.contract.id or entry["contract_version"] != p.contract.version):
            raise RunBlocked("catalogue read-back differs from prepared release")
        ev = Recorder(plat)
        complete_key = f"openlineage/{p.id}/{run_id}/COMPLETE.json"
        if not plat.evidence.exists(complete_key):
            ev.complete(run_id, p.id, p.contract, intent["landing_prefix"], p.target["table"],
                        intent["assertions"], rec["rows_upserted"], rec["criterion_results"],
                        rec["policy_decision_id"], snapshot_id=snapshot)
        if not ev.verify_complete(run_id, p.id, p.target["table"], snapshot,
                                  rec["policy_decision_id"], rec["criterion_results"]):
            raise RunBlocked("terminal evidence does not match prepared release")
        rec["position_end"] = intent["position"] if not isinstance(intent["position"], dict) else (
            f"manifest:{len(intent['position'])} objects")
        rec.update(status="published", end_time=ev.terminal_time(run_id, p.id))
        rec["requires_final_authorization"] = True
        evidence_hash = ev.record_once(rec)
        residency.observe(p, plat)
        if intent["binding"] != residency.binding(Pipeline.load(p.path), plat):
            raise RunBlocked("release binding changed at commit")
        # No distributed transaction spans OPA and PostgreSQL. Keep the last check next to the CAS.
        authorization = _authorize(p, plat, intent["policy_facts"])
        store.compare_and_set_with_holds(p.id, intent["version"], intent["position"], set(intent["holds"]),
                                         release_key=intent["release_key"], release_run_id=run_id,
                                         authorization=authorization)
        rec["authorization"] = authorization
        rec["evidence_hash"] = evidence_hash
        if intent["release_key"] is not None:
            try:
                residency.require(p, plat)
                quarantine.delete_key_hold(plat, p.id, p.kit["partition_key"], intent["release_key"])
            except Exception as cleanup_error:
                rec["held_cleanup_pending"] = type(cleanup_error).__name__
        # Telemetry is not a release transaction; a metrics sink failure must not change committed status.
        try:
            if not _is_carried(intent):                       # no records were read, so there is nothing to measure
                metrics.record(p.id, {"records_received": rec["count_received"],
                                      "records_quarantined": rec["count_quarantined"],
                                      "validity_rate": intent["validity_rate"]})
                metrics.flush()
        except Exception as metric_error:
            rec["metrics_error"] = type(metric_error).__name__
        return rec
    except SimulatedCrash:
        raise
    except Exception as e:
        if store.is_release_committed(p.id, run_id):
            return rec
        # Leave PREPARED intact; the next admitted run resumes this exact intent.
        # No second terminal OpenLineage event or checkpoint advancement.
        rec.pop("position_end", None)
        rec.update(status="published_post_step_error", error=_reason(e), end_time=utcnow())
        return rec


def _run(p: Pipeline, plat: Platform, crash_after: int | None = None, bypass_held_key: str | None = None,
         replay_records: list[dict] | None = None, skip: list[str] | None = None, skip_reason: str = "") -> dict:
    try:
        location_receipt = residency.observe(p, plat)
        admitted_binding = residency.binding(p, plat)
    except residency.ResidencyDenied:
        return _residency_failure(p)
    store = PositionStore(plat.position_dsn)
    stream = residency.stream_identity(p, plat)
    if stream and not store.stream_matches(p.id, stream):
        return {"pipeline_id": p.id, "status": "failed", "error": "source stream changed; restore the last approved "
                "stream configuration and retry, or stop and request a reviewed migration"}
    pending = store.pending_release(p.id)
    work = store.erasure_work(p.id)
    if work and not work.get("clean"):
        return {"pipeline_id": p.id, "status": "failed", "error": "retry the incomplete erasure"}
    if pending and pending["binding"] != admitted_binding:
        # The old rules approved this candidate. Process the data again with the current rules.
        try:
            _abandon(p, plat, store, pending, "the policy, contract or deployment settings changed before the release")
        except Exception as e:
            return {**pending["record"], "status": "published_post_step_error", "error": _reason(e),
                    "end_time": utcnow()}
    elif pending:
        if pending.get("kind") == "checkpoint":
            return _finish_checkpoint(p, plat, store, pending)
        return _finish_release(p, plat, store, pending, crash_after)
    if work:
        previous = store.last_data_release(p.id)
        if not previous:
            raise RunBlocked("erasure has no prior release")
        if previous.get("policy_facts") and previous["record"]["contract_sha256"] == p.contract.sha256():
            return _restore_release(p, plat, store, previous, work["snapshot"], work["deleted"], work["erasure"])
        # The key and old files are gone. Do not carry the old schema into the new release.
        store.erasure_phase(p.id, None)
    run_id = uuid7()
    rec: dict[str, Any] = {"run_id": run_id, "pipeline_id": p.id, "pattern_id": p.pattern, "contract_id": p.contract.id,
                           "contract_version": p.contract.version, "start_time": utcnow(), "status": "running",
                           "residency_admission": location_receipt, "release_binding": admitted_binding,
                           "contract_sha256": p.contract.sha256(), "policy_bundle_sha256": policy.bundle_digest()}
    ev = Recorder(plat)
    start_key = ""
    try:
        start_key = ev.start(run_id, p.id, p.spec["owner"])
    except Exception:  # nosec B110
        start_key = ""
    pos, version = store.get(p.id)
    rec["position_start"] = pos if not isinstance(pos, dict) else f"manifest:{len(pos)} objects"
    ctx = Ctx(p, plat, pos, run_id, skip or [])
    adapter = adapters.get(p.spec["source"]["adapter"])
    staged = None
    try:
        p.output_port()
        if skip:
            _check_skip(p, skip, skip_reason)
            rec.update(skipped=skip, skip_reason=skip_reason)
        if replay_records is not None:
            payload = adapters.Payload(name=f"replay-{bypass_held_key}.jsonl",
                                       data=("\n".join(json.dumps(r, default=str) for r in replay_records)).encode())
            acq = adapters.Acquired(payloads=[payload], new_position=pos, control_total=len(replay_records))
        else:
            acq = adapter.acquire(ctx)
        residency.require(p, plat)  # acquisition may have outlived the admission window
        if not acq.payloads:
            if (acq.control_total or 0) != len(acq.skipped):
                raise RunBlocked(f"the source has {acq.control_total} records but the reader gave none")
            _quarantine_skipped(plat, p, run_id, acq.skipped, skip_reason)
            if not ev.verify_start(start_key, run_id, p.id):
                raise RunBlocked("T6 failed: missing START for empty/skip-only run")
            intent = {"kind": "checkpoint", "run_id": run_id, "binding": admitted_binding,
                      "stream": stream, "version": version, "position": acq.new_position,
                      "holds": [], "release_key": None,
                      "record": rec}
            store.prepare_release(p.id, run_id, intent)
            prepared = store.pending_release(p.id)
            if prepared is None or prepared["run_id"] != run_id:
                raise RunBlocked("durable checkpoint intent was not read back")
            return _finish_checkpoint(p, plat, store, prepared)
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
        metadata_fields = {"P3": {"_at"}, "P4": {"_at", "_seq"}}.get(p.pattern, set())
        result = validate(records, p.contract, metadata_fields=metadata_fields)
        if result.payload_errors:
            quarantine.put_payload(plat, p.id, run_id, rec["landing_uris"], result.payload_errors)
            raise RunBlocked("; ".join(result.payload_errors))
        key = ctx.secret("prod/platform/tokenisation-key").encode()
        passed_tokens = [(r, _suppression_token(p, key, r)) for r in result.passed]
        failed_all = list(result.failed) + list(parse_invalid)
        failed_tokens = [(r, reasons, _suppression_token(p, key, r)) for r, reasons in failed_all]
        suppressed = store.suppressed_tokens(p.id, [t for _, t in passed_tokens if t] +
                                              [t for _, _, t in failed_tokens if t])
        candidate_rows = [r for r, t in passed_tokens if t not in suppressed]
        failed_all = [(r, reasons) for r, reasons, t in failed_tokens if t not in suppressed]
        count_suppressed = len(passed_tokens) + len(failed_tokens) - len(candidate_rows) - len(failed_all)
        passed, held, new_holds = _key_hold(store, p, candidate_rows, failed_all, bypass_held_key)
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
                   quarantine_reasons=q_counts, count_suppressed=count_suppressed)
        actions = protect.decide(p.contract, plat.region, plat.opa_url)
        protected = protect.apply(passed, actions, key)
        cdc_heads: dict = {}
        count_stale_cdc = 0
        if acq.log_ordered:
            tokens = [cdc_order.token_for_key(tuple(r[k] for k in p.contract.keys), key) for r in protected]
            tokens += [cdc_order.token_for_key(k, key) for k in deletes]
            protected, deletes, cdc_heads, count_stale_cdc = cdc_order.filter_changes(
                protected, deletes, delete_seqs, p.contract.keys, key, store.cdc_heads(p.id, tokens))
            count_passed -= count_stale_cdc
            rec.update(count_passed=count_passed, count_stale_cdc=count_stale_cdc)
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
        audit = trusted.read_branch(plat, staged, p.contract.arrow_schema().names)
        rec_result = reconcile.check(control, p.spec["controls"]["tolerance"], total_received, count_passed,
                                     count_quarantined, audit, p.contract.keys, compared_deletes, delete_limit,
                                     expected_state=staged.expected_state,
                                     suppressed=count_suppressed + count_stale_cdc)
        rec["reconciliation"] = rec_result
        start_exists = ev.verify_start(start_key, run_id, p.id)
        landing_verified = sum(1 for landed_item in landed if landing.verify(plat, landed_item, run_id, p.id))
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
        decision = policy.require_publish_decision(decision)
        _require_identity(plat, decision_id)
        if decision_id is None:
            decision_id = hashlib.sha256(json.dumps([facts, decision], sort_keys=True,
                default=str).encode()).hexdigest()[:32]
        rec["policy_decision_source"] = "opa-server" if plat.opa_url else "local-cli"
        rec["policy_input_sha256"] = policy.input_digest(facts)
        rec["policy_allow"] = decision["allow"]
        rec.update(policy_decision_id=decision_id, criterion_results=decision["criteria"])
        if not decision["allow"]:
            raise RunBlocked("publish denied: " + "; ".join(decision["deny"]))
        rec["residency_release"] = residency.observe(p, plat)
        if admitted_binding != residency.binding(p, plat):
            raise RunBlocked("policy, contract or deployment binding changed before release")
        quarantine.put_key_hold(plat, p.id, run_id, held)
        intent = {
            "run_id": run_id, "binding": admitted_binding,
            "policy_facts": facts, "stream": stream,
        "snapshot": staged.audit_snapshot, "base": staged.base_snapshot, "branch": staged.branch,
            "version": version, "position": acq.new_position, "holds": sorted(new_holds),
            "validity_rate": round(1 - len(failed_all) / max(total_received, 1), 4),
            "cdc_heads": cdc_heads,
            "release_key": bypass_held_key, "record": rec, "assertions": result.assertions,
            "landing_prefix": plat.landing.uri(f"{p.spec['source']['source_id']}/{p.id}"),
        }
        store.prepare_release(p.id, run_id, intent)
        # Read the persisted intent even on the first attempt to use the same recovery path.
        prepared = store.pending_release(p.id)
        if prepared is None or prepared["run_id"] != run_id:
            raise RunBlocked("durable release intent was not read back")
        return _finish_release(p, plat, store, prepared, crash_after)
    except SimulatedCrash:
        raise
    except Exception as e:
        # A transaction can commit before its acknowledgement reaches the worker.
        # Never discard a branch or emit FAIL until the ledger disproves preparation.
        durable = store.pending_release(p.id)
        if durable and durable["run_id"] == run_id:
            status = "checkpoint_pending" if durable.get("kind") == "checkpoint" else "published_post_step_error"
            return {**rec, "status": status, "error": _reason(e)}
        if isinstance(e, residency.ResidencyDenied):
            return {**_residency_failure(p), "run_id": run_id,
                    "error": "residency admission no longer valid; further data access stopped"}
        rec.update(status="failed", error=f"{type(e).__name__}: {e}" if plat.region == "local"
                   else type(e).__name__, end_time=utcnow())
        rec["evidence_hash"] = ev.record(rec)      # first: a failure of the cleanup must not remove the evidence
        for step in (lambda: ev.fail(run_id, p.id, rec["error"]), lambda: trusted.discard(plat, staged)):
            try:
                step()
            except Exception as cleanup_error:
                rec.setdefault("cleanup_errors", []).append(type(cleanup_error).__name__)
        metrics.record(p.id, {"run_failed": 1})
        metrics.flush()
        return rec
