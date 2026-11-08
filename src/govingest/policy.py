"""CP2 Policy Engine client. All decisions come from OPA (Section 6.3, rule 4)."""
from __future__ import annotations

import json
import os
import shutil
import subprocess  # nosec B404
import tempfile
from pathlib import Path

import requests

from .platform import REPO_ROOT

POLICY_DIRS = [REPO_ROOT / "policies" / "ingest", REPO_ROOT / "policies" / "data"]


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
