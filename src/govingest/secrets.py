"""CP4 secret resolution. Production uses the platform vault. Local runs use a file vault outside the repository."""
from __future__ import annotations

import json
import os

from .workspace import Workspace


def resolve(ref: str, ws: Workspace) -> str:
    env_name = "GOVINGEST_SECRET_" + ref.upper().replace("/", "_").replace("-", "_")
    if env_name in os.environ:
        return os.environ[env_name]
    vault = ws.vault / "secrets.json"
    if vault.exists():
        data = json.loads(vault.read_text())
        if ref in data:
            return data[ref]
    raise KeyError(f"secret not found: {ref}")


def put(ref: str, value: str, ws: Workspace) -> None:
    vault = ws.vault / "secrets.json"
    data = json.loads(vault.read_text()) if vault.exists() else {}
    data[ref] = value
    vault.write_text(json.dumps(data))
    os.chmod(vault, 0o600)
