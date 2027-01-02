"""Deterministic verification checks for end-to-end tests (Gap 1, Gap 2, Gap 3).

verify_data: Check transferred data, protection controls, and quality rules.
verify_reject: Check quarantine writes and OPA T1 denial.
verify_opa_decisions: Cross-check evidence records against OPA decision logs.
"""
from __future__ import annotations

import json
import re
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import TextIO

from . import evidence, policy, protect, residency, trusted
from .evidence import chains
from .platform import REPO_ROOT, Platform
from .position import PositionStore
from .spec import Pipeline
from .sqlsafe import connect
from .sqlsafe import ident as sql_ident
from .validate import _threshold_ok, _violates, unsupported_rules

TOKEN_RE = re.compile(r"^tok_[0-9a-f]{32}$")
POSTCODE_DISTRICT_RE = re.compile(r"^[A-Z]{1,2}[0-9][A-Z0-9]?$")


@dataclass
class VerifyDataResult:
    """Result of verify_data for one pipeline."""
    pipeline_id: str
    table: str
    success: bool
    row_count: int
    expected_rows: int | None
    pk_ok: bool
    protection_checks: list[str]
    quality_checks: list[str]
    errors: list[str]


@dataclass
class VerifyRejectResult:
    """Result of verify_reject for one pipeline."""
    pipeline_id: str
    success: bool
    quarantined_count: int
    expected_quarantined: int
    failed_criterion: str | None
    expected_criterion: str
    trusted_rows: int
    expected_trusted_rows: int
    errors: list[str]


def _load_pipelines(repo_root: Path) -> list[Pipeline]:
    """Load all pipeline specifications from the repository."""
    specs = sorted((repo_root / "products").glob("*/*/*.pipeline.yaml"))
    return [Pipeline.load(str(s)) for s in specs]


def _parse_expected(arg: str | None) -> dict[str, int]:
    """Parse comma-separated key=value pairs into a dict."""
    if not arg:
        return {}
    out = {}
    for item in arg.split(","):
        k, sep, v = item.partition("=")
        if not sep or not k.strip() or k.strip() in out or not v.strip().isdigit():
            raise ValueError("invalid or duplicate expected count")
        out[k.strip()] = int(v.strip())
    return out


def verify_data(
    plat: Platform,
    pipelines: list[str] | None = None,
    min_rows: int = 1,
    expected_rows: dict[str, int] | None = None,
    expected_received: dict[str, int] | None = None,
) -> list[VerifyDataResult]:
    """Check transferred data, protection controls, and quality rules.

    For each pipeline:
    1. Load the target table and check row count.
    2. Check primary key non-null and uniqueness.
    3. Check ODCS protection controls (remove, tokenise, truncate_postcode_district).
    4. Check domain and numeric quality rules.
    """
    expected_rows = expected_rows or {}
    expected_received = expected_received or {}
    all_pipelines = _load_pipelines(REPO_ROOT)

    known = {p.id for p in all_pipelines}
    selected = set(pipelines) if pipelines is not None else known
    if (not selected or len(known) != len(all_pipelines) or selected - known
            or (pipelines is not None and len(pipelines) != len(selected))
            or (expected_rows and set(expected_rows) != selected) or set(expected_received) - selected):
        raise ValueError("empty, unknown, duplicate or inconsistent pipeline inventory")
    all_pipelines = [p for p in all_pipelines if p.id in selected]
    results = []
    for p in all_pipelines:
        errors: list[str] = []
        protection_checks: list[str] = []
        quality_checks: list[str] = []
        row_count = 0
        pk_ok = True
        exp_rows = expected_rows.get(p.id)

        try:
            residency.require(p, plat)
            tbl = trusted.read_committed(plat, p.id, p.target["table"])
            row_count = tbl.num_rows

            if row_count < min_rows:
                errors.append(f"row_count {row_count} < min_rows {min_rows}")

            if exp_rows is not None and row_count != exp_rows:
                errors.append(f"row_count {row_count} != expected {exp_rows}")

            if p.id in expected_received:
                total_received = PositionStore(plat.position_dsn).received(p.id)
                if total_received != expected_received[p.id]:
                    errors.append(f"count_received {total_received} != expected {expected_received[p.id]}")

            keys = p.contract.keys
            col_names = tbl.column_names
            for k in keys:
                if k not in col_names:
                    errors.append(f"primary_key {k} not in table")
                    pk_ok = False
                else:
                    col = tbl.column(k)
                    null_count = col.null_count
                    if null_count > 0:
                        errors.append(f"primary_key {k} has {null_count} nulls")
                        pk_ok = False

            if pk_ok and keys:
                key_tuples = set()
                for i in range(row_count):
                    key_tuple = tuple(
                        tbl.column(k)[i].as_py() for k in keys
                    )
                    key_tuples.add(key_tuple)
                if len(key_tuples) != row_count:
                    errors.append(f"primary_key not unique: {len(key_tuples)} unique vs {row_count} rows")
                    pk_ok = False

            actions = protect.decide(p.contract, plat.region, plat.opa_url)

            for f in p.contract.fields:
                action = actions.get(f.name, "keep")

                if action == "remove":
                    if f.name in col_names:
                        errors.append(f"protection:remove: {f.name} still in table")
                    else:
                        protection_checks.append(f"{f.name}:remove")

                elif action == "tokenise":
                    if f.name not in col_names:
                        errors.append(f"protection:tokenise: {f.name} not in table")
                    else:
                        col = tbl.column(f.name)
                        non_null = [v.as_py() for v in col if v.as_py() is not None]
                        if not non_null:
                            if f.required:
                                errors.append(f"protection:tokenise: {f.name} has no non-null values but is required")
                        else:
                            for v in non_null:
                                if not TOKEN_RE.match(str(v)):
                                    errors.append(f"protection:tokenise: {f.name} has non-token value")
                                    break
                                if "@" in str(v):
                                    errors.append(f"protection:tokenise: {f.name} contains @")
                                    break
                            else:
                                protection_checks.append(f"{f.name}:tokenise")

                elif action == "truncate_postcode_district":
                    if f.name not in col_names:
                        errors.append(f"protection:truncate: {f.name} not in table")
                    else:
                        col = tbl.column(f.name)
                        non_null = [v.as_py() for v in col if v.as_py() is not None]
                        if not non_null:
                            errors.append(f"protection:truncate: {f.name} has no non-null values")
                        else:
                            for v in non_null:
                                s = str(v)
                                if " " in s:
                                    errors.append(f"protection:truncate: {f.name} contains space")
                                    break
                                if not POSTCODE_DISTRICT_RE.match(s):
                                    errors.append(f"protection:truncate: {f.name} has invalid district format")
                                    break
                            else:
                                protection_checks.append(f"{f.name}:truncate")

                elif action == "keep" and f.dpv_category:
                    legal_basis = f.custom.get("dpvLegalBasis")
                    if not legal_basis:
                        errors.append(f"protection:keep: {f.name} has dpvCategory but no dpvLegalBasis")
                    else:
                        if f.name in col_names:
                            col = tbl.column(f.name)
                            non_null_count = sum(1 for v in col if v.as_py() is not None)
                            if non_null_count == 0:
                                errors.append(f"protection:keep: {f.name} has no non-null values")
                            else:
                                protection_checks.append(f"{f.name}:keep_legal_basis")

            errors += unsupported_rules(p.contract)
            for f in p.contract.fields:
                for rule in f.quality:
                    if rule.get("type", "library") != "library" or f.name not in col_names:
                        continue
                    label = f"{f.name}:{rule.get('metric')}"
                    if actions.get(f.name) in ("tokenise", "truncate_postcode_district"):
                        quality_checks.append(f"{label}: not applicable after {actions[f.name]}")
                        continue
                    bad = sum(_violates(rule, v) for v in tbl.column(f.name).to_pylist())
                    if _threshold_ok(rule, bad):
                        quality_checks.append(label)
                    else:
                        errors.append(f"quality:{label}: {bad} rows do not obey the rule")

                if f.required and f.name in col_names:
                    col = tbl.column(f.name)
                    null_count = col.null_count
                    if null_count > 0:
                        errors.append(f"quality:required: {f.name} has {null_count} nulls")
                    else:
                        quality_checks.append(f"{f.name}:required")

            sql_rules = [r for r in p.contract.table_quality if r.get("type") == "sql"]
            sql_rules += [r for f in p.contract.fields for r in f.quality if r.get("type") == "sql"]
            if sql_rules:
                con = connect()
                sql_ident(p.contract.object["name"])
                con.register(p.contract.object["name"], tbl)
                for rule in sql_rules:
                    fetched = con.execute(rule["query"]).fetchone()
                    n = fetched[0] if fetched else 0
                    if not _threshold_ok(rule, n):
                        errors.append(f"quality:sql:{rule.get('name', 'rule')}: the result {n} does not obey the rule")
                    else:
                        quality_checks.append(f"sql:{rule.get('name', 'rule')}")

        except Exception as e:
            errors.append(f"exception: {type(e).__name__}: {e}")

        results.append(VerifyDataResult(
            pipeline_id=p.id,
            table=p.target["table"],
            success=len(errors) == 0,
            row_count=row_count,
            expected_rows=exp_rows,
            pk_ok=pk_ok,
            protection_checks=protection_checks,
            quality_checks=quality_checks,
            errors=errors,
        ))

    return results


def verify_reject(
    plat: Platform,
    pipeline_id: str,
    expected_quarantined: int,
    expected_failed_criterion: str,
    expected_event_type: str,
    expected_trusted_rows: int,
    deadline: float | None = None,
) -> VerifyRejectResult:
    if deadline is None:
        deadline = time.monotonic() + evidence.CHECK_SECONDS
    with evidence.database_checks(plat, deadline, pipeline_id) as (entries, chain_ok):
        return _check_rejection(plat, pipeline_id, expected_quarantined, expected_failed_criterion,
                                expected_event_type, expected_trusted_rows, entries, chain_ok)


def _check_rejection(
    plat: Platform,
    pipeline_id: str,
    expected_quarantined: int,
    expected_failed_criterion: str,
    expected_event_type: str,
    expected_trusted_rows: int,
    entries: list[dict],
    chain_ok: dict[str, bool],
) -> VerifyRejectResult:
    """Check quarantine writes and OPA T1 denial.

    1. Latest evidence record for the pipeline has status=failed and expected criterion failed.
    2. Quarantine store contains expected number of records with expected event_type.
    3. Trusted table row count matches expected (audit branch discarded).
    4. Evidence chain is intact.
    """
    errors: list[str] = []
    quarantined_count = 0
    failed_criterion = None
    trusted_rows = 0

    if not entries:
        errors.append(f"no evidence entries for {pipeline_id}")
    else:
        latest = entries[-1]["record"]
        if latest.get("status") != "failed":
            errors.append(f"latest status is {latest.get('status')}, expected failed")

        quarantined_count = latest.get("count_quarantined", 0)
        if quarantined_count != expected_quarantined:
            errors.append(f"count_quarantined {quarantined_count} != expected {expected_quarantined}")

        criterion_results = latest.get("criterion_results", {})
        failed_criterion = next(
            (k for k, v in criterion_results.items() if v == "fail"), None
        )
        if failed_criterion != expected_failed_criterion:
            errors.append(f"failed_criterion {failed_criterion} != expected {expected_failed_criterion}")

        decision_id = latest.get("policy_decision_id", "")
        try:
            uuid.UUID(decision_id)
        except (ValueError, TypeError):
            errors.append(f"policy_decision_id is not a valid UUID: {decision_id}")

        run_id = latest.get("run_id", "")
        q_prefix = f"{pipeline_id}/{run_id}/"
        q_keys = plat.quarantine.list(q_prefix)
        if not q_keys:
            errors.append(f"no quarantine objects under {q_prefix}")
        else:
            total_records = 0
            event_type_matches = 0
            reason_matches = 0
            for key in q_keys:
                if key.endswith(".jsonl"):
                    content = plat.quarantine.get(key).decode()
                    for line in content.strip().split("\n"):
                        if line:
                            rec = json.loads(line)
                            total_records += 1
                            if rec.get("record", {}).get("event_type") == expected_event_type:
                                event_type_matches += 1
                            reasons = rec.get("reasons", [])
                            if any("invalidValues:event_type" in r for r in reasons):
                                reason_matches += 1
            if total_records != expected_quarantined:
                errors.append(f"quarantine records {total_records} != expected {expected_quarantined}")
            if event_type_matches != expected_quarantined:
                errors.append(f"event_type matches {event_type_matches} != expected {expected_quarantined}")
            if reason_matches != expected_quarantined:
                errors.append(f"reason invalidValues:event_type {reason_matches} != expected {expected_quarantined}")

    try:
        all_pipelines = _load_pipelines(REPO_ROOT)
        p = next((p for p in all_pipelines if p.id == pipeline_id), None)
        if not p:
            errors.append("unknown pipeline")
        else:
            residency.require(p, plat)
            tbl = trusted.read_committed(plat, p.id, p.target["table"])
            trusted_rows = tbl.num_rows
            if trusted_rows != expected_trusted_rows:
                errors.append(f"trusted_rows {trusted_rows} != expected {expected_trusted_rows}")
    except Exception as e:
        errors.append(f"exception loading trusted table: {type(e).__name__}: {e}")

    if not chain_ok.get(pipeline_id, False) or not all(chain_ok.values()):
        broken = [k for k, v in chain_ok.items() if not v]
        errors.append(f"broken evidence chains: {broken}")

    return VerifyRejectResult(
        pipeline_id=pipeline_id,
        success=len(errors) == 0,
        quarantined_count=quarantined_count,
        expected_quarantined=expected_quarantined,
        failed_criterion=failed_criterion,
        expected_criterion=expected_failed_criterion,
        trusted_rows=trusted_rows,
        expected_trusted_rows=expected_trusted_rows,
        errors=errors,
    )


def verify_opa_decisions(
    log_input: TextIO,
    plat: Platform,
    require_server_decisions: bool = False,
) -> tuple[bool, list[str]]:
    """Cross-check evidence records against OPA decision logs.

    1. Parse OPA server decision logs (NDJSON).
    2. Check all published and publish-denied records against the OPA log.
    3. Return (success, errors).
    """
    errors: list[str] = []
    decisions_checked = 0

    opa_log: dict[str, dict] = {}

    for line in log_input:
        line = line.strip()
        if not line or not line.startswith("{"):
            continue
        try:
            entry = json.loads(line)
        except json.JSONDecodeError:
            continue

        if "decision_id" not in entry:
            continue

        path = entry.get("path", "")
        if path.lstrip("/") not in ("ingest/publish/decision", "ingest/protect/decision"):
            continue

        decision_id = entry["decision_id"]
        if decision_id in opa_log:
            existing = opa_log[decision_id]
            if any(existing.get(k) != entry.get(k) for k in ("path", "result", "input")):
                errors.append(f"duplicate decision_id {decision_id} with different results")
                return False, errors
        opa_log[decision_id] = entry

    chain_data = chains(plat)
    committed = PositionStore(plat.position_dsn).authorizations()
    recorded = {(pid, e["record"].get("run_id")) for pid, entries in chain_data.items() for e in entries}
    if committed.keys() - recorded:
        errors.append("committed authorization lacks run evidence")
    for (pipeline, run), intent in committed.items():
        try:
            receipt = intent["authorization"]
            policy.check_authorization(intent, receipt)
            checks = [receipt]
            if "carried_from_run_id" in intent["record"]:
                restore = intent["record"]["restore_authorization"]
                policy.check_authorization(intent, restore)
                if (intent["record"]["restore_input_sha256"] != restore["publish"]["input_sha256"]
                        or (require_server_decisions and
                            intent["record"]["restore_decision_id"] != restore["publish"]["decision_id"])):
                    raise ValueError("restore identity mismatch")
                checks.append(restore)
            for pair in checks:
                for kind in ("protect", "publish"):
                    proof = pair[kind]
                    if not require_server_decisions and not proof["decision_id"]:
                        continue
                    uuid.UUID(str(proof["decision_id"]))
                    actual = opa_log[proof["decision_id"]]
                    if (actual["path"].lstrip("/") != f"ingest/{kind}/decision"
                            or policy.input_digest(actual["input"]) != proof["input_sha256"]
                            or actual["result"] != proof["result"]):
                        raise ValueError("decision mismatch")
        except (ValueError, TypeError, KeyError):
            errors.append(f"{pipeline}: missing or invalid authorization for {run}")

    for pipeline_id, entries in chain_data.items():
        for entry in entries:
            rec = entry["record"]
            status = rec.get("status")
            error_msg = rec.get("error", "")

            if status == "published" or rec.get("policy_allow") is False or "publish denied:" in error_msg:
                if rec.get("requires_final_authorization"):
                    intent = committed.get((pipeline_id, rec["run_id"]), {})
                    if not intent or any(rec.get(k) != intent["record"].get(k) for k in (
                            "restore_authorization", "restore_input_sha256", "restore_decision_id")):
                        errors.append(f"{pipeline_id}: missing commit or mismatched restoration receipt")
                decision_id = rec.get("policy_decision_id")

                if require_server_decisions:
                    if not decision_id:
                        errors.append(f"{pipeline_id}: missing policy_decision_id")
                        continue
                    try:
                        uuid.UUID(decision_id)
                    except (ValueError, TypeError):
                        errors.append(f"{pipeline_id}: policy_decision_id is not a UUID: {decision_id}")
                        continue

                if decision_id and decision_id in opa_log:
                    opa_entry = opa_log[decision_id]
                    if opa_entry["path"].lstrip("/") != "ingest/publish/decision":
                        errors.append(f"{pipeline_id}: unexpected decision path")
                    result = opa_entry.get("result", {})
                    input_data = opa_entry.get("input", {})

                    opa_criteria = result.get("criteria", {})
                    rec_criteria = rec.get("criterion_results", {})
                    if opa_criteria != rec_criteria:
                        errors.append(f"{pipeline_id}: criteria mismatch for {decision_id}")

                    opa_allow = result.get("allow")
                    expected_allow = status == "published"
                    if opa_allow != expected_allow:
                        errors.append(
                            f"{pipeline_id}: allow mismatch for {decision_id}: "
                            f"OPA={opa_allow}, expected={expected_allow}")

                    opa_pipeline_id = input_data.get("pipeline", {}).get("pipeline_id")
                    if opa_pipeline_id != rec.get("pipeline_id"):
                        errors.append(f"{pipeline_id}: pipeline_id mismatch in OPA input for {decision_id}")

                    if rec.get("policy_decision_source") == "opa-server":
                        from .policy import input_digest
                        if rec.get("policy_input_sha256") != input_digest(input_data):
                            errors.append(f"{pipeline_id}: OPA input digest mismatch for {decision_id}")

                    decisions_checked += 1
                elif decision_id and require_server_decisions:
                    errors.append(f"{pipeline_id}: decision_id {decision_id} not in OPA log")

    if decisions_checked == 0:
        errors.append("no publish decisions checked")

    return len(errors) == 0, errors
