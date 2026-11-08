"""govingest command line. CI uses the same commands as a developer (Makefile and .github/workflows)."""
from __future__ import annotations

import argparse
import json
import subprocess  # nosec B404
import sys
import tempfile
from pathlib import Path

import yaml

from . import compat, policy, runner, trusted
from .assemble import assemble
from .contract import Contract
from .evidence import verify_chain
from .platform import REPO_ROOT, Platform
from .standards import errors, load_yaml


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
    print(f"schema validation: {len(_files(REPO_ROOT))} files, {bad} errors")
    return 1 if bad else 0


def cmd_policy(a) -> int:
    """G7: admission policy (policies/ingest/spec.rego) for each pipeline."""
    bad = 0
    for spec_path in sorted((REPO_ROOT / "products").glob("*/*/*.pipeline.yaml")):
        spec = load_yaml(spec_path)
        doc = {"spec": spec, "contract": load_yaml(spec_path.parent / spec["contract"]["path"]),
               "product": load_yaml(spec_path.parent / spec["product"]["path"])}
        deny = policy.evaluate("data.ingest.spec.deny", doc) or []
        status = "PASS" if not deny else "FAIL"
        print(f"{status} {spec['pipeline_id']}" + "".join(f"\n     deny: {d}" for d in deny))
        bad += len(deny)
    return 1 if bad else 0


def cmd_compat(a) -> int:
    """G5: compare each contract with the version on the base branch (default origin/main)."""
    bad = 0
    for f in sorted((REPO_ROOT / "products").glob("*/*/*.odcs.yaml")):
        rel = f.relative_to(REPO_ROOT).as_posix()
        # Reviewed: fixed git command as an argument list, no shell.
        old = subprocess.run(["git", "-C", str(REPO_ROOT), "show", f"{a.base}:{rel}"],  # nosec B603 B607
                             capture_output=True, text=True)
        if old.returncode != 0:
            print(f"NEW  {rel}")
            continue
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as fh:
            fh.write(old.stdout)
        problems = compat.check(Contract.load(fh.name), Contract.load(f))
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
    rec = runner.run(str(spec))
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
    s = p.spec["source"]
    keys = [resolve(r, plat.secrets_dir) for r in (s["secret_ref"], s.get("next_secret_ref")) if r]
    srv = serve(Topic(plat.kafka, plat.topic(p.kit["topic"])), keys, p.kit["timestamp_tolerance_seconds"],
                a.port or p.kit.get("receiver_port", 8443), p.kit.get("partition_key"), a.host)
    print(f"receiver for {p.id} on {a.host}:{srv.server_address[1]}", flush=True)
    srv.serve_forever()
    return 0


def cmd_release(a) -> int:
    print(runner.release_key(Platform.from_env(), a.pipeline_id, a.key))
    return 0


def cmd_erase(a) -> int:
    from .spec import Pipeline
    p = Pipeline.load(a.spec)
    print(trusted.erase(Platform.from_env(), p.contract, p.target["table"], [tuple(json.loads(a.key))]))
    return 0


def cmd_verify_evidence(a) -> int:
    result = verify_chain(Platform.from_env())
    for pipeline, ok in sorted(result.items()):
        print(f"{'intact' if ok else 'BROKEN'}  {pipeline}")
    print("evidence chains:", "intact" if result and all(result.values()) else "BROKEN or empty")
    return 0 if result and all(result.values()) else 1


def cmd_report(a) -> int:
    """One line for each run record and each catalogue entry. --require-published fails if a pipeline has no
    published run (the end-to-end check uses it)."""
    from .evidence import chains
    plat = Platform.from_env()
    published = set()
    print(f"{'pipeline':20} {'status':12} {'recv':>5} {'pass':>5} {'quar':>5}  T1-T8     decision")
    for pipeline, entries in sorted(chains(plat).items()):
        for e in entries:
            r = e["record"]
            crit = "".join("P" if v == "pass" else "F" for _, v in sorted(r.get("criterion_results", {}).items()))
            print(f"{pipeline:20} {r['status']:12} {r.get('count_received', 0):>5} {r.get('count_passed', 0):>5} "
                  f"{r.get('count_quarantined', 0):>5}  {crit:9} {r.get('policy_decision_id', '')}")
            if r["status"] == "published":
                published.add(pipeline)
    print()
    cat = trusted.catalog(plat)
    for key in plat.catalogue.list("entries/"):
        e = json.loads(plat.catalogue.get(key))
        rows = cat.load_table(trusted.ident(e["table"])).scan().to_arrow().num_rows
        print(f"{e['table']:34} rows={rows:<5} product={e['product_id']} contract={e['contract_id']} {e['contract_version']}")
    missing = [p for p in (a.require_published or "").split(",") if p and p not in published]
    if missing:
        print("NOT PUBLISHED:", ", ".join(missing))
        return 1
    return 0


def cmd_show_run(a) -> int:
    """The latest published run of one pipeline: run record, OpenLineage COMPLETE event, catalogue entry, DCAT."""
    from .evidence import chains
    plat = Platform.from_env()
    entries = [e for e in chains(plat).get(a.pipeline_id, []) if e["record"]["status"] == "published"]
    if not entries:
        print(f"no published run for {a.pipeline_id}")
        return 1
    with_rows = [x for x in entries if x["record"].get("rows_upserted", 0) > 0]
    e = (with_rows or entries)[-1]                 # the latest published run that wrote rows, if there is one
    run_id = e["record"]["run_id"]
    out = {"evidence": e,
           "openlineage_complete": json.loads(plat.evidence.get(f"openlineage/{a.pipeline_id}/{run_id}/COMPLETE.json")),
           "catalogue_entry": json.loads(plat.catalogue.get(f"entries/{_table_of(a.pipeline_id, plat)}.json")),
           "dcat": json.loads(plat.catalogue.get(f"dcat/{_table_of(a.pipeline_id, plat)}.jsonld"))}
    print(json.dumps(out, indent=2, default=str))
    return 0


def _table_of(pipeline_id: str, plat) -> str:
    for spec_path in (REPO_ROOT / "products").glob("*/*/*.pipeline.yaml"):
        if load_yaml(spec_path)["pipeline_id"] == pipeline_id:
            return load_yaml(spec_path)["target"]["table"]
    raise KeyError(pipeline_id)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="govingest")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("validate").set_defaults(fn=cmd_validate)
    sub.add_parser("policy").set_defaults(fn=cmd_policy)
    c = sub.add_parser("compat"); c.add_argument("--base", default="origin/main"); c.set_defaults(fn=cmd_compat)
    c = sub.add_parser("assemble"); c.add_argument("--out", default=str(REPO_ROOT / "build")); c.set_defaults(fn=cmd_assemble)
    c = sub.add_parser("run"); c.add_argument("spec"); c.set_defaults(fn=cmd_run)
    c = sub.add_parser("receive"); c.add_argument("spec"); c.add_argument("--port", type=int)
    c.add_argument("--host", default="127.0.0.1", help="0.0.0.0 in a container"); c.set_defaults(fn=cmd_receive)
    c = sub.add_parser("release-key"); c.add_argument("pipeline_id"); c.add_argument("key"); c.set_defaults(fn=cmd_release)
    c = sub.add_parser("erase"); c.add_argument("spec"); c.add_argument("key", help='JSON list, for example ["A00001"]'); c.set_defaults(fn=cmd_erase)
    sub.add_parser("verify-evidence").set_defaults(fn=cmd_verify_evidence)
    c = sub.add_parser("show-run"); c.add_argument("pipeline_id"); c.set_defaults(fn=cmd_show_run)
    c = sub.add_parser("report"); c.add_argument("--require-published", help="comma-separated pipeline IDs")
    c.set_defaults(fn=cmd_report)
    a = ap.parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
