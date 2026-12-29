"""SP3 Landing Writer: write each payload unchanged, one time, with a SHA-256 hash and an envelope (D4).

The store refuses a second write to the same key (conditional create). Bucket retention (S3 or MinIO Object
Lock, GCS retention lock, Azure immutability policy) stops a delete or change during the retention period."""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

from obstore.exceptions import NotFoundError

from .platform import Platform, utcnow


@dataclass
class Landed:
    uri: str
    key: str
    sha256: str
    size: int
    name: str


def land(plat: Platform, source_id: str, pipeline_id: str, run_id: str, name: str, payload: bytes,
         meta: dict) -> Landed:
    day = utcnow()[:10].replace("-", "/")
    key = f"{source_id}/{pipeline_id}/{day}/{run_id}/{name}"       # name can hold the source key path
    digest = hashlib.sha256(payload).hexdigest()
    uri = plat.landing.create(key, payload)
    envelope = {"run_id": run_id, "pipeline_id": pipeline_id, "source_id": source_id, "name": name, "uri": uri,
                "sha256": digest, "size": len(payload), "received_at": utcnow(), **meta}
    plat.landing.create(key + ".envelope.json", json.dumps(envelope, indent=2, default=str).encode())
    return Landed(uri=uri, key=key, sha256=digest, size=len(payload), name=name)


def read(plat: Platform, landed: Landed) -> bytes:
    data = plat.landing.get_uri(landed.uri)
    if hashlib.sha256(data).hexdigest() != landed.sha256:
        raise IOError(f"landing object changed after write: {landed.uri}")
    return data


def verify(plat: Platform, landed: Landed, run_id: str, pipeline_id: str) -> bool:
    """Check actual bytes and the envelope rather than merely object existence."""
    try:
        payload = read(plat, landed)
        envelope = json.loads(plat.landing.get(landed.key + ".envelope.json"))
        return (len(payload) == landed.size and envelope["sha256"] == landed.sha256
                and envelope["size"] == landed.size and envelope["uri"] == landed.uri
                and envelope["run_id"] == run_id and envelope["pipeline_id"] == pipeline_id)
    except (OSError, ValueError, KeyError, TypeError, NotFoundError):
        return False
