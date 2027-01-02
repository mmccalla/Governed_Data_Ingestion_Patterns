"""CP2 Policy Engine client. All decisions come from OPA (Section 6.3, rule 4)."""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess  # nosec B404
import tempfile
from pathlib import Path

import requests

from .platform import REPO_ROOT

POLICY_DIRS = [REPO_ROOT / "policies" / "ingest", REPO_ROOT / "policies" / "data"]


def bundle_digest() -> str:
    """Hash the exact packaged policy/data inputs; deployment must attest the server matches."""
    entries = {path.relative_to(REPO_ROOT).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
               for directory in POLICY_DIRS for path in sorted(directory.rglob("*")) if path.is_file()}
    return hashlib.sha256(json.dumps(entries, sort_keys=True).encode()).hexdigest()


def input_digest(doc: dict) -> str:
    """Stable digest for the JSON input subset (normalise integral floats from OPA logs)."""
    def normalise(value):
        if isinstance(value, float) and value.is_integer():
            return int(value)
        if isinstance(value, list):
            return [normalise(v) for v in value]
        if isinstance(value, dict):
            return {k: normalise(v) for k, v in value.items()}
        return value
    return hashlib.sha256(json.dumps(normalise(doc), sort_keys=True, allow_nan=False).encode()).hexdigest()


def opa_bin() -> str:
    for cand in (os.environ.get("OPA_BIN"), shutil.which("opa"), str(Path.home() / "bin" / "opa")):
        if cand and Path(cand).exists():
            return cand
    raise RuntimeError("OPA binary not found. Set OPA_BIN.")


def decide(query: str, input_doc: dict, opa_url: str | None = None) -> tuple[object, str | None]:
    """Return the value and the decision ID. At run time the OPA service answers through its REST API
    (POST /v1/data/<path>). With decision logs on, OPA gives a decision_id that matches its decision log, so
    the run record points at the logged decision. Without a service (CI gates), the opa CLI evaluates."""
    if opa_url:
        path = query.removeprefix("data.").replace(".", "/")
        r = requests.post(f"{opa_url.rstrip('/')}/v1/data/{path}", json={"input": input_doc}, timeout=15)
        r.raise_for_status()
        body = r.json()
        return body.get("result"), body.get("decision_id")
    return evaluate(query, input_doc), None


def evaluate(query: str, input_doc: dict) -> object:
    """Evaluate one Rego query with the repository policies and return the value."""
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fh:
        json.dump(input_doc, fh, default=str)
        input_path = fh.name
    try:
        args = [opa_bin(), "eval", "--format", "json", "--input", input_path]
        for d in POLICY_DIRS:
            args += ["--data", str(d)]
        args.append(query)
        # Reviewed: argument list, no shell, binary from OPA_BIN or PATH, fixed policy paths.
        res = subprocess.run(args, capture_output=True, text=True, check=True)  # nosec B603
        out = json.loads(res.stdout)
        return out["result"][0]["expressions"][0]["value"] if out.get("result") else None
    finally:
        os.unlink(input_path)


TRUST_CRITERIA = frozenset(f"T{i}" for i in range(1, 9))


def require_denials(value: object) -> list[str]:
    """An undefined decision is a failure, not the empty valid deny set."""
    if not isinstance(value, list) or any(not isinstance(v, str) or not v for v in value):
        raise ValueError("admission policy returned an undefined or malformed deny set")
    return value


def require_publish_decision(value: object) -> dict:
    """Validate the complete OPA response before the caller can publish."""
    if not isinstance(value, dict):
        raise ValueError("publish policy returned an undefined or malformed decision")
    criteria = value.get("criteria")
    denies = value.get("deny")
    allow = value.get("allow")
    if not isinstance(criteria, dict) or set(criteria) != TRUST_CRITERIA:
        raise ValueError("publish decision must contain exactly T1 to T8")
    if any(v not in ("pass", "fail") for v in criteria.values()):
        raise ValueError("publish decision contains an invalid criterion status")
    reasons = require_denials(denies)
    passed = all(v == "pass" for v in criteria.values())
    if type(allow) is not bool or allow != (passed and not reasons) or (not passed and not reasons):
        raise ValueError("publish decision has inconsistent allow, criteria and denial reasons")
    return value


def check_authorization(intent: dict, receipts: dict) -> None:
    """Compare a release's approval with the exact input and field actions prepared for that data."""
    facts = intent["policy_facts"]
    publish = receipts["publish"]
    if (publish["input_sha256"] != input_digest(facts)
            or not require_publish_decision(publish["result"])["allow"]
            or receipts["protect"]["result"] != {k: f["action"] for k, f in facts["protection"].items()}):
        raise ValueError("authorization differs from prepared release")
