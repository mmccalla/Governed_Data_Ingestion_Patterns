"""govingest command line. CI uses the same commands as a developer (Makefile and .github/workflows)."""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path

import yaml

from . import compat, policy, runner, trusted
from .assemble import assemble
from .contract import Contract
from .evidence import verify_chain
from .standards import errors, load_yaml
from .workspace import REPO_ROOT, Workspace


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
        old = subprocess.run(["git", "-C", str(REPO_ROOT), "show", f"{a.base}:{rel}"], capture_output=True, text=True)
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
    from .adapters.event_receiver import serve
    from .buffer import Topic
    from .secrets import resolve
    from .spec import Pipeline
    p = Pipeline.load(a.spec)
    ws = Workspace.from_env()
    s = p.spec["source"]
    keys = [resolve(r, ws) for r in (s["secret_ref"], s.get("next_secret_ref")) if r]
    srv = serve(Topic(ws, p.kit["topic"]), keys, p.kit["timestamp_tolerance_seconds"], a.port or p.kit.get("receiver_port", 8443))
    print(f"receiver for {p.id} on port {srv.server_address[1]}")
    srv.serve_forever()
    return 0


def cmd_release(a) -> int:
    print(runner.release_key(Workspace.from_env(), a.pipeline_id, a.key))
    return 0


def cmd_erase(a) -> int:
    from .spec import Pipeline
    p = Pipeline.load(a.spec)
    key = tuple(json.loads(a.key))
    print(trusted.erase(Workspace.from_env(), p.contract, p.target["table"], [key]))
    return 0


def cmd_verify_evidence(a) -> int:
    ok = verify_chain(Workspace.from_env().evidence / "records.jsonl")
    print("evidence chain:", "intact" if ok else "BROKEN")
    return 0 if ok else 1


def cmd_deploy(a) -> int:
    """Copy assembled artefacts to the target (local folder here, Composer bucket and Kafka Connect in GCP)."""
    src, dst = Path(a.build), Path(a.target)
    m = json.loads((src / "manifest.json").read_text())
    for pid, v in m["pipelines"].items():
        for name in v["outputs"]:
            (dst / name).parent.mkdir(parents=True, exist_ok=True)
            (dst / name).write_bytes((src / name).read_bytes())
    (dst / "deployed-manifest.json").write_text(json.dumps(m, indent=2))
    print(f"deployed {len(m['pipelines'])} pipelines to {dst}")
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="govingest")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("validate").set_defaults(fn=cmd_validate)
    sub.add_parser("policy").set_defaults(fn=cmd_policy)
    c = sub.add_parser("compat"); c.add_argument("--base", default="origin/main"); c.set_defaults(fn=cmd_compat)
    c = sub.add_parser("assemble"); c.add_argument("--out", default=str(REPO_ROOT / "build")); c.set_defaults(fn=cmd_assemble)
    c = sub.add_parser("run"); c.add_argument("spec"); c.set_defaults(fn=cmd_run)
    c = sub.add_parser("receive"); c.add_argument("spec"); c.add_argument("--port", type=int); c.set_defaults(fn=cmd_receive)
    c = sub.add_parser("release-key"); c.add_argument("pipeline_id"); c.add_argument("key"); c.set_defaults(fn=cmd_release)
    c = sub.add_parser("erase"); c.add_argument("spec"); c.add_argument("key", help='JSON list, for example ["A00001"]'); c.set_defaults(fn=cmd_erase)
    sub.add_parser("verify-evidence").set_defaults(fn=cmd_verify_evidence)
    c = sub.add_parser("deploy"); c.add_argument("--build", default=str(REPO_ROOT / "build")); c.add_argument("--target", required=True); c.set_defaults(fn=cmd_deploy)
    a = ap.parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
