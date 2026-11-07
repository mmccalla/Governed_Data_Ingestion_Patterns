"""SP3 Landing Writer: write each payload unchanged, one time, with a SHA-256 hash and an envelope (D4)."""
from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from pathlib import Path

from .workspace import Workspace, utcnow


@dataclass
class Landed:
    uri: str
    sha256: str
    size: int
    name: str


def land(ws: Workspace, source_id: str, pipeline_id: str, run_id: str, name: str, payload: bytes, meta: dict) -> Landed:
    day = utcnow()[:10].replace("-", "/")
    path = ws.landing / source_id / pipeline_id / day / run_id / name   # name can hold the source key path
    path.parent.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256(payload).hexdigest()
    # O_EXCL: the write fails if the object exists. This is the local form of write-once retention (PC2).
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    with os.fdopen(fd, "wb") as fh:
        fh.write(payload)
        fh.flush()
        os.fsync(fh.fileno())
    os.chmod(path, 0o444)
    envelope = {"run_id": run_id, "pipeline_id": pipeline_id, "source_id": source_id, "name": name,
                "sha256": digest, "size": len(payload), "received_at": utcnow(), **meta}
    env_path = path.with_name(path.name + ".envelope.json")
    env_path.write_text(json.dumps(envelope, indent=2))
    os.chmod(env_path, 0o444)
    return Landed(uri=str(path), sha256=digest, size=len(payload), name=name)


def read(landed: Landed) -> bytes:
    data = Path(landed.uri).read_bytes()
    if hashlib.sha256(data).hexdigest() != landed.sha256:
        raise IOError(f"landing object changed after write: {landed.uri}")
    return data
