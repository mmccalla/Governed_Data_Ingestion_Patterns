"""CP4 secret resolution from a mounted Kubernetes Secret (D10).

Each secret reference maps to one file: prod/crm/api-client is the file prod.crm.api-client in
GOVINGEST_SECRETS_DIR. In the cloud, External Secrets Operator copies the values from Google Secret Manager,
AWS Secrets Manager or Azure Key Vault into that Kubernetes Secret. The code never holds a cloud credential."""
from __future__ import annotations

import os
import re
from pathlib import Path

_REF = re.compile(r"^(dev|test|prod)/[a-z0-9-]+/[a-z0-9-]+$")


def key(ref: str) -> str:
    """Kubernetes Secret key for a reference. Secret keys cannot contain '/'."""
    if not _REF.match(ref):
        raise ValueError(f"bad secret reference: {ref}")
    return ref.replace("/", ".")


def resolve(ref: str, secrets_dir: Path) -> str:
    env_name = "GOVINGEST_SECRET_" + ref.upper().replace("/", "_").replace("-", "_")
    if env_name in os.environ:                     # for a process outside Kubernetes, for example CI
        return os.environ[env_name]
    path = Path(secrets_dir) / key(ref)
    try:
        return path.read_text().strip()
    except FileNotFoundError as e:
        raise KeyError(f"secret not found: {ref} (expected file {path})") from e
