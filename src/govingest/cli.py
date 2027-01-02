"""govingest command line. CI uses the same commands as a developer (Makefile and .github/workflows)."""
from __future__ import annotations

import argparse
import json
import signal
import subprocess  # nosec B404
import sys
import tempfile
import threading
import time
from pathlib import Path

import yaml

from . import catalogue, compat, evidence, policy, residency, runner, trusted, verify
from .assemble import assemble
from .contract import Contract
from .evidence import signed_checkpoint_heads, verify_anchored_chain
from .platform import REPO_ROOT, Platform
from .spec import Pipeline
from .standards import errors, load_yaml
from .validate import unsupported_rules


def _files(repo: Path):
    return sorted((repo / "products").glob("*/*/*.yaml"))


def cmd_validate(a) -> int:
    """G2 to G4: every ODCS, ODPS and pipeline file against its official schema."""
    bad = 0
    for f in _files(REPO_ROOT):
        kind = "odcs" if f.name.endswith(".odcs.yaml") else "odps" if f.name.endswith(".odps.yaml") else "pipeline"
        for e in errors(kind, load_yaml(f)):
            print(f"FAIL {f.relative_to(REPO_ROOT)}: {e}")
            bad += 1
        for e in unsupported_rules(Contract.load(f)) if kind == "odcs" else []:
            print(f"FAIL {f.relative_to(REPO_ROOT)}: {e}")
            bad += 1
    print(f"schema validation: {len(_files(REPO_ROOT))} files, {bad} errors")
    return 1 if bad else 0


def cmd_policy(a) -> int:
    """G7: admission policy (policies/ingest/spec.rego) for each pipeline."""
    bad = 0
    for spec_path in sorted((REPO_ROOT / "products").glob("*/*/*.pipeline.yaml")):
        spec = load_yaml(spec_path)
        doc = {"spec": spec, "contract": load_yaml(spec_path.parent / spec["contract"]["path"]),
               "product": load_yaml(spec_path.parent / spec["product"]["path"])}
        try:
            deny = policy.require_denials(policy.evaluate("data.ingest.spec.deny", doc))
        except (ValueError, RuntimeError, OSError, subprocess.SubprocessError):
            print(f"FAIL {spec['pipeline_id']}: admission policy unavailable or malformed")
            bad += 1
            continue
        status = "PASS" if not deny else "FAIL"
        print(f"{status} {spec['pipeline_id']}" + "".join(f"\n     deny: {d}" for d in deny))
        bad += len(deny)
    return 1 if bad else 0


def cmd_compat(a) -> int:
    """G5: compare each contract with the version on the base branch (default origin/main)."""
    verified = subprocess.run(  # nosec B603 B607
        ["git", "-C", str(REPO_ROOT), "rev-parse", "--verify", "--quiet", f"{a.base}^{{commit}}"],
        capture_output=True, text=True)
    if verified.returncode != 0:
        print(f"compat: base ref {a.base} is not a valid commit")
        return 1
    bad = 0
    base_files = subprocess.run(["git", "-C", str(REPO_ROOT), "ls-tree", "-r", "--name-only",  # nosec B603 B607
                                 a.base, "--", "products"], capture_output=True, text=True, check=True).stdout.split()
    with tempfile.TemporaryDirectory() as tmp:
        for rel in (f for f in base_files if f.endswith(".odcs.yaml") and not (REPO_ROOT / f).exists()):
            text = subprocess.run(["git", "-C", str(REPO_ROOT), "show", f"{a.base}:{rel}"],  # nosec B603 B607
                                  capture_output=True, text=True, check=True).stdout
            if yaml.safe_load(text).get("status") not in ("deprecated", "retired"):
                print(f"FAIL {rel}\n     contract removed before its status was deprecated or retired (D20)")
                bad += 1
        for f in sorted((REPO_ROOT / "products").glob("*/*/*.odcs.yaml")):
            rel = f.relative_to(REPO_ROOT).as_posix()
            exists = subprocess.run(  # nosec B603 B607
                ["git", "-C", str(REPO_ROOT), "cat-file", "-e", f"{a.base}:{rel}"],
                capture_output=True, text=True)
            if exists.returncode != 0:
                print(f"NEW  {rel}")
                continue
            old = subprocess.run(["git", "-C", str(REPO_ROOT), "show", f"{a.base}:{rel}"],  # nosec B603 B607
                                 capture_output=True, text=True)
            if old.returncode != 0:
                print(old.stderr.strip() or f"compat: cannot read {a.base}:{rel}")
                return 1
            old_path = Path(tmp) / rel.replace("/", "_")
            old_path.write_text(old.stdout)
            problems = compat.check(Contract.load(old_path), Contract.load(f))
            print(("FAIL " if problems else "PASS ") + rel + "".join(f"\n     {p}" for p in problems))
            bad += len(problems)
    return 1 if bad else 0


def cmd_assemble(a) -> int:
    out = Path(a.out)
    m = assemble(REPO_ROOT, out)
    for pid, v in m["pipelines"].items():
        print(f"{pid:22} {v['pattern']}  " + ", ".join(sorted(v["outputs"])))
    return 0


def cmd_run(a) -> int:
    spec = Path(a.spec)
    if not spec.exists() and (REPO_ROOT / spec).exists():
        spec = REPO_ROOT / spec                      # DAGs give paths relative to the repository root
    rec = runner.run(str(spec), skip=a.skip, reason=a.reason)
    print(json.dumps(rec, indent=2, default=str))
    return 0 if rec["status"] in ("published", "no_new_data") else 1


def cmd_receive(a) -> int:
    """Run the AQ3 webhook receiver (one Kubernetes Deployment for each P3 pipeline)."""
    from .adapters.event_receiver import serve
    from .buffer import Topic
    from .secrets import resolve
    from .spec import Pipeline
    p = Pipeline.load(a.spec)
    plat = Platform.from_env()
    def admit() -> None:
        residency.require(p, Platform.from_env())

    admit()
    s = p.spec["source"]
    refs = [r for r in (s["secret_ref"], s.get("next_secret_ref")) if r]

    def keys() -> list[str]:
        return [resolve(r, plat.secrets_dir) for r in refs]
    keys()                                             # an absent secret stops the start, not the first request
    srv = serve(Topic(plat.kafka, plat.topic(p.kit["topic"])), keys, p.kit["timestamp_tolerance_seconds"],
                a.port or p.kit.get("receiver_port", 8443), p.kit.get("partition_key"), a.host,
                endpoint_path=s.get("endpoint_path", "/hooks/payments"), admit=admit)
    print(f"receiver for {p.id} on {a.host}:{srv.server_address[1]}", flush=True)
    srv.serve_forever()
    return 0



def cmd_preflight(a) -> int:
    """Fail before connector registration or scheduled ingress can begin."""
    plat = Platform.from_env()
    try:
        for spec_path in sorted((REPO_ROOT / "products").glob("*/*/*.pipeline.yaml")):
            residency.require(Pipeline.load(spec_path), plat)
    except (ValueError, OSError):
        print("preflight denied; no ingress activation", file=sys.stderr)
        return 1
    return 0


def cmd_release(a) -> int:
    try:
        print(runner.release_key(Platform.from_env(), a.pipeline_id, a.key, force=a.force))
    except runner.HeldRecordsExist as e:
        print(f"WARNING: {e}")
        return 1
    return 0


def cmd_replay(a) -> int:
    spec = Path(a.spec)
    if not spec.exists() and (REPO_ROOT / spec).exists():
        spec = REPO_ROOT / spec
    rec = runner.replay(str(spec), a.key)
    print(json.dumps(rec, indent=2, default=str))
    return 0 if rec["status"] in ("published", "no_new_data") else 1


def cmd_erase(a) -> int:
    receipt = runner.erase(a.spec, json.loads(a.key))
    print(json.dumps(receipt, indent=2, default=str))
    return 0 if receipt.get("release_restored") else 1


def cmd_released_snapshot(a) -> int:
    p = Pipeline.load(a.spec)
    plat = Platform.from_env()
    try:
        residency.require(p, plat)
        snapshot = trusted.committed_snapshot(plat, p.id, p.target["table"])
    except (ValueError, OSError) as e:
        print(f"release unavailable: {type(e).__name__}", file=sys.stderr)
        return 1
    print(json.dumps({"pipeline_id": p.id, "table": p.target["table"], "snapshot_id": snapshot}))
    return 0


def cmd_verify_evidence(a) -> int:
    plat = Platform.from_env()
    if plat.region != "local" and cmd_preflight(a):
        return 1
    supplied = [getattr(a, k, None) for k in ("signed_anchor", "anchor_public_key", "checkpoint_id")]
    try:
        if any(supplied):
            if not all(supplied):
                raise ValueError("specify signed anchor, independent public key and expected checkpoint ID")
            anchors = signed_checkpoint_heads(json.loads(Path(str(supplied[0])).read_bytes()),
                                              Path(str(supplied[1])).read_bytes(), str(supplied[2]))
            result = verify_anchored_chain(plat, anchors)
        elif a.database_anchor or plat.region == "local":
            print("anchor: the database of this platform, which is not independent proof")
            with evidence.database_checks(plat, a.deadline) as (_, result):
                pass
        else:
            raise ValueError("specify an independently signed checkpoint or --database-anchor")
    except (OSError, ValueError, KeyError, TypeError):
        print("evidence chains: invalid or missing checkpoint", file=sys.stderr)
        return 1
    for pipeline, ok in sorted(result.items()):
        print(f"{'intact' if ok else 'BROKEN'}  {pipeline}")
    print("evidence chains:", "intact" if result and all(result.values()) else "BROKEN or empty")
    return 0 if result and all(result.values()) else 1


def cmd_report(a) -> int:
    """One line for each run record and each catalogue entry. --require-published fails if a pipeline has no
    published run (the end-to-end check uses it)."""
    from .evidence import chains
    from .position import PositionStore
    plat = Platform.from_env()
    if plat.region != "local" and cmd_preflight(a):
        return 1
    store = PositionStore(plat.position_dsn)
    published = set()
    print(f"{'pipeline':20} {'status':12} {'recv':>5} {'pass':>5} {'quar':>5}  T1-T8     decision")
    for pipeline, entries in sorted(chains(plat).items()):
        for e in entries:
            r = e["record"]
            crit = "".join("P" if v == "pass" else "F" for _, v in sorted(r.get("criterion_results", {}).items()))
            print(f"{pipeline:20} {r['status']:12} {r.get('count_received', 0):>5} {r.get('count_passed', 0):>5} "
                  f"{r.get('count_quarantined', 0):>5}  {crit:9} {r.get('policy_decision_id', '')}")
            if r["status"] == "published" and store.is_release_committed(pipeline, r["run_id"]):
                published.add(pipeline)
            elif r["status"] == "published_post_step_error":
                print(f"{pipeline:20} published_post_step_error needs recovery before --require-published")
    print()
    for pipeline in sorted(published):
        try:
            table = _table_of(pipeline, plat)
            _, e = trusted.committed_receipt(plat, pipeline, table)
            rows = trusted.read_committed(plat, pipeline, table).num_rows
            print(f"{table:34} rows={rows:<5} product={e['product_id']} "
                  f"contract={e['contract_id']} {e['contract_version']}")
        except Exception as exc:
            print(f"unverified release: {type(exc).__name__}", file=sys.stderr)
            return 1
    missing = [p for p in (a.require_published or "").split(",")
               if p and (p not in published or store.pending_release(p) is not None)]
    if missing:
        print("NOT PUBLISHED:", ", ".join(missing))
        return 1
    return 0


def cmd_show_run(a) -> int:
    """The latest published run of one pipeline: run record, OpenLineage COMPLETE event, catalogue entry, DCAT."""
    plat = Platform.from_env()
    try:
        table = _table_of(a.pipeline_id, plat)
        e, entry = trusted.committed_receipt(plat, a.pipeline_id, table)
        run_id = e["record"]["run_id"]
        out = {"evidence": e, "catalogue_entry": entry, "dcat": catalogue.distribution(entry),
               "openlineage_complete": json.loads(plat.evidence.get(
                   f"openlineage/{a.pipeline_id}/{run_id}/COMPLETE.json"))}
    except Exception as exc:
        print(f"release unavailable: {type(exc).__name__}", file=sys.stderr)
        return 1
    print(json.dumps(out, indent=2, default=str))
    return 0


def cmd_verify_data(a) -> int:
    """Gap 1: Deterministic check of transferred data, protection controls, and quality rules."""
    plat = Platform.from_env()
    if plat.region != "local" and cmd_preflight(a):
        return 1
    pipelines = a.pipelines.split(",") if a.pipelines else None
    try:
        results = verify.verify_data(
            plat, pipelines=pipelines, min_rows=a.min_rows,
            expected_rows=verify._parse_expected(a.expected_rows),
            expected_received=verify._parse_expected(a.expected_received))
    except ValueError as exc:
        print(f"verification denied: {exc}", file=sys.stderr)
        return 1
    all_ok = bool(results)
    for r in results:
        status = "PASS" if r.success else "FAIL"
        prot = ", ".join(r.protection_checks) if r.protection_checks else "none"
        qual = ", ".join(r.quality_checks) if r.quality_checks else "none"
        print(f"{status} {r.pipeline_id}: table={r.table} rows={r.row_count} pk={r.pk_ok} "
              f"protection=[{prot}] quality=[{qual}]")
        for e in r.errors:
            print(f"  ERROR: {e}")
        if not r.success:
            all_ok = False
    return 0 if all_ok else 1


def cmd_verify_reject(a) -> int:
    """Gap 2: Check quarantine writes and OPA T1 denial."""
    plat = Platform.from_env()
    if plat.region != "local" and cmd_preflight(a):
        return 1
    result = verify.verify_reject(
        plat, pipeline_id=a.pipeline, expected_quarantined=a.expected_quarantined,
        expected_failed_criterion=a.expected_failed_criterion,
        expected_event_type=a.expected_event_type, expected_trusted_rows=a.expected_trusted_rows, deadline=a.deadline)
    status = "PASS" if result.success else "FAIL"
    print(f"{status} {result.pipeline_id}: quarantined={result.quarantined_count} "
          f"criterion={result.failed_criterion} trusted_rows={result.trusted_rows}")
    for e in result.errors:
        print(f"  ERROR: {e}")
    return 0 if result.success else 1


def cmd_verify_opa_decisions(a) -> int:
    """Gap 3: Cross-check evidence records against OPA decision logs."""
    plat = Platform.from_env()
    if plat.region != "local" and cmd_preflight(a):
        return 1
    if a.log_file == "-":
        log_input = sys.stdin
    else:
        log_input = open(a.log_file)
    try:
        success, errors = verify.verify_opa_decisions(log_input, plat,
            require_server_decisions=a.require_server_decisions)
    finally:
        if a.log_file != "-":
            log_input.close()
    status = "PASS" if success else "FAIL"
    print(f"{status} verify-opa-decisions")
    for e in errors:
        print(f"  ERROR: {e}")
    return 0 if success else 1


def _table_of(pipeline_id: str, plat) -> str:
    for spec_path in (REPO_ROOT / "products").glob("*/*/*.pipeline.yaml"):
        if load_yaml(spec_path)["pipeline_id"] == pipeline_id:
            return load_yaml(spec_path)["target"]["table"]
    raise KeyError(pipeline_id)


class _DeadlineExpired(KeyboardInterrupt):
    """Interrupt blocking driver waits without being swallowed by validation handlers."""


def _expire(signum, frame):
    raise _DeadlineExpired()


def _bounded_check(a) -> int:
    a.deadline = time.monotonic() + evidence.CHECK_SECONDS
    # The Unix CLI interrupts Python and psycopg waits, including preflight and schema setup.
    alarm = threading.current_thread() is threading.main_thread() and hasattr(signal, "setitimer")
    if alarm:
        previous = signal.signal(signal.SIGALRM, _expire)
    try:
        if alarm:
            signal.setitimer(signal.ITIMER_REAL, evidence.CHECK_SECONDS)
        return a.fn(a)
    except (evidence.CheckBusy, _DeadlineExpired):
        print("busy: verification deadline reached", file=sys.stderr)
        return 1
    finally:
        if alarm:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, previous)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="govingest")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("validate").set_defaults(fn=cmd_validate)
    sub.add_parser("policy").set_defaults(fn=cmd_policy)
    sub.add_parser("preflight").set_defaults(fn=cmd_preflight)
    c = sub.add_parser("compat")
    c.add_argument("--base", default="origin/main")
    c.set_defaults(fn=cmd_compat)
    c = sub.add_parser("assemble")
    c.add_argument("--out", default=str(REPO_ROOT / "build"))
    c.set_defaults(fn=cmd_assemble)
    c = sub.add_parser("run")
    c.add_argument("spec")
    c.add_argument("--skip", action="append", metavar="PARTITION:OFFSET",
                   help="P3 and P4: put this Kafka message in quarantine and continue. Needs --reason.")
    c.add_argument("--reason", default="", help="the ticket and the decision of the data owner")
    c.set_defaults(fn=cmd_run)
    c = sub.add_parser("receive")
    c.add_argument("spec")
    c.add_argument("--port", type=int)
    c.add_argument("--host", default="127.0.0.1", help="0.0.0.0 in a container")
    c.set_defaults(fn=cmd_receive)
    c = sub.add_parser("release-key")
    c.add_argument("pipeline_id")
    c.add_argument("key")
    c.add_argument("--force", action="store_true")
    c.set_defaults(fn=cmd_release)
    c = sub.add_parser("release")
    c.add_argument("pipeline_id")
    c.add_argument("key")
    c.add_argument("--force", action="store_true")
    c.set_defaults(fn=cmd_release)
    c = sub.add_parser("replay")
    c.add_argument("spec")
    c.add_argument("--key", required=True)
    c.set_defaults(fn=cmd_replay)
    c = sub.add_parser("erase")
    c.add_argument("spec")
    c.add_argument("key", help='JSON list, for example ["A00001"]')
    c.set_defaults(fn=cmd_erase)
    c = sub.add_parser("verify-evidence")
    c.add_argument("--signed-anchor")
    c.add_argument("--anchor-public-key")
    c.add_argument("--checkpoint-id")
    c.add_argument("--database-anchor", action="store_true",
                   help="use the positions in the platform database; this is not independent proof")
    c.set_defaults(fn=cmd_verify_evidence)
    c = sub.add_parser("released-snapshot")
    c.add_argument("spec")
    c.set_defaults(fn=cmd_released_snapshot)
    c = sub.add_parser("show-run")
    c.add_argument("pipeline_id")
    c.set_defaults(fn=cmd_show_run)
    c = sub.add_parser("report")
    c.add_argument("--require-published", help="comma-separated pipeline IDs")
    c.set_defaults(fn=cmd_report)
    c = sub.add_parser("verify-data", help="Gap 1: check transferred data, protection, and quality")
    c.add_argument("--pipelines", help="comma-separated pipeline IDs (default: all)")
    c.add_argument("--min-rows", type=int, default=1, help="minimum row count (default: 1)")
    c.add_argument("--expected-rows", help="pipeline=count pairs, e.g. supplier-prices-p1=430")
    c.add_argument("--expected-received", help="pipeline=count pairs for total count_received")
    c.set_defaults(fn=cmd_verify_data)
    c = sub.add_parser("verify-reject", help="Gap 2: check quarantine and OPA denial")
    c.add_argument("--pipeline", required=True, help="pipeline ID")
    c.add_argument("--expected-quarantined", type=int, required=True, help="expected quarantine count")
    c.add_argument("--expected-failed-criterion", required=True, help="expected failed criterion, e.g. T1")
    c.add_argument("--expected-event-type", required=True, help="expected event_type in quarantine")
    c.add_argument("--expected-trusted-rows", type=int, required=True, help="expected trusted table rows")
    c.set_defaults(fn=cmd_verify_reject)
    c = sub.add_parser("verify-opa-decisions", help="Gap 3: cross-check OPA decision logs")
    c.add_argument("--log-file", required=True, help="OPA decision log file (- for stdin)")
    c.add_argument("--require-server-decisions", action="store_true",
                   help="require all decisions to be server UUIDs")
    c.set_defaults(fn=cmd_verify_opa_decisions)
    a = ap.parse_args(argv)
    if a.fn == cmd_verify_reject or (a.fn == cmd_verify_evidence and not (
            a.signed_anchor or a.anchor_public_key or a.checkpoint_id)):
        return _bounded_check(a)
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
