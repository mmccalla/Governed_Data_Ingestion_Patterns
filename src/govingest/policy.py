"""CP2 Policy Engine client. All decisions come from OPA (Section 6.3, rule 4)."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

from .workspace import REPO_ROOT

POLICY_DIRS = [REPO_ROOT / "policies" / "ingest", REPO_ROOT / "policies" / "data"]


def opa_bin() -> str:
    for cand in (os.environ.get("OPA_BIN"), shutil.which("opa"), str(Path.home() / "bin" / "opa")):
        if cand and Path(cand).exists():
            return cand
    raise RuntimeError("OPA binary not found. Set OPA_BIN.")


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
        res = subprocess.run(args, capture_output=True, text=True, check=True)
        out = json.loads(res.stdout)
        return out["result"][0]["expressions"][0]["value"] if out.get("result") else None
    finally:
        os.unlink(input_path)
