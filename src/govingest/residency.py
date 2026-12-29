"""Pre-acquisition location admission, fail closed on unverified cloud evidence.

The independently provisioned Ed25519 trust root must be read-only to workloads.
A signature authenticates an issuer's assertions, not the actual geographic
facts: cloud deployment must independently verify resource locations and the
workload binding before issuing a short-lived witness. Local mode is synthetic
only and never qualifies as production residency evidence.
"""
from __future__ import annotations

import base64
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
from urllib.parse import urlsplit

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from cryptography.hazmat.primitives.serialization import load_pem_public_key
from psycopg import ProgrammingError
from psycopg.conninfo import conninfo_to_dict

from .platform import REPO_ROOT, ZONES, Platform, catalog_properties
from .policy import bundle_digest
from .spec import Pipeline

ROOT = Path("/var/run/govingest/residency")
MAX_AGE_SECONDS = 900
MAX_BYTES = 65536
REQUIRED_RESOURCES = frozenset({
    "compute", "buffer", "landing", "quarantine", "warehouse", "catalogue",
    "evidence", "position", "secrets", "logs", "backups",
})
LOCAL_ENDPOINTS = frozenset({"localhost", "127.0.0.1", "::1", "silo", "minio", "pg", "kafka",
                             "lakekeeper", "opa", "connect", "oms-db", "oms-db-rw", "platform-pg-rw",
                             "platform-kafka-bootstrap", "sftp-suppliers", "crm-api"})


def _local_host(host: str | None) -> bool:
    if not host:
        return False
    host = host.removesuffix(".svc.cluster.local").removesuffix(".svc").removesuffix(".govingest")
    return host in LOCAL_ENDPOINTS



class ResidencyDenied(ValueError):
    """No verified admission; no acquisition or storage side effects permitted."""


def scoped_url(value: str) -> str:
    """Bind endpoint identity without passwords, userinfo, query or fragments."""
    parsed = urlsplit(value)
    if not parsed.scheme:
        return value
    host = parsed.hostname or ""
    if parsed.scheme in {"abfs", "abfss"} and parsed.username:
        host = f"{parsed.username}@{host}"  # container name, not a credential
    if parsed.port is not None:
        host += f":{parsed.port}"
    return f"{parsed.scheme}://{host}{parsed.path}"


def _zones(plat: Platform) -> dict[str, str]:
    return {z: os.environ.get(f"GOVINGEST_{z.upper()}_URL", f"{plat.store_url.rstrip('/')}/{z}") for z in ZONES}


def _json_bytes(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def binding(p: Pipeline, plat: Platform) -> str:
    """Fingerprint exact product/contract/spec + effective configured destinations (no credentials)."""
    connection = conninfo_to_dict(plat.position_dsn)
    facts = {
        "pipeline": p.raw_spec,
        "contract": p.contract.sha256(),
        "product": p.product,
        "region": plat.region,
        "namespace": plat.namespace,
        "zones": {k: scoped_url(v) for k, v in _zones(plat).items()},
        "position": {k: connection.get(k) for k in ("host", "hostaddr", "port", "dbname")},
        "buffer": plat.kafka.get("bootstrap.servers"),
        "catalogue": {name: {key: scoped_url(value) for key, value in catalog_properties(name).items()
                             if key in {"uri", "warehouse", "warehouse-location", "type", "s3.endpoint",
                                        "s3.region", "gcs.project-id", "adls.account-name"}}
                      for name in {os.environ.get("GOVINGEST_CATALOG", "govingest"),
                                   p.spec["source"].get("catalog_name", "partner")}},
        "source_endpoints": {k: scoped_url(v) for k, v in p.spec.get("source", {}).items()
                             if isinstance(v, str) and ("://" in v or k in {"host", "port", "database"})},
        "catalogue_name": os.environ.get("GOVINGEST_CATALOG", "govingest"),
        "storage_endpoint": scoped_url(os.environ.get("AWS_ENDPOINT_URL", "")),
        "workload": os.environ.get("GOVINGEST_WORKLOAD_IDENTITY", ""),
        "policy_bundle": bundle_digest(),
        "policy_endpoint": scoped_url(plat.opa_url or ""),
    }
    return hashlib.sha256(_json_bytes(facts)).hexdigest()


def _local_store(value: str) -> bool:
    u = urlsplit(value)
    if u.scheme == "file" and not u.netloc:
        return True
    endpoint = urlsplit(os.environ.get("AWS_ENDPOINT_URL", ""))
    return u.scheme == "s3" and _local_host(endpoint.hostname)


def _local_configuration(p: Pipeline, plat: Platform) -> bool:
    if plat.namespace != "ingest.local" or not all(_local_store(v) for v in _zones(plat).values()):
        return False
    connection = conninfo_to_dict(plat.position_dsn)
    if not all(_local_host(h) for h in str(connection.get("host") or "").split(",")):
        return False
    if connection.get("hostaddr") and not all(_local_host(h) for h in str(connection["hostaddr"]).split(",")):
        return False
    for server in (plat.kafka.get("bootstrap.servers") or "").split(","):
        if server and not _local_host(urlsplit("//" + server).hostname):
            return False
    if plat.opa_url and not _local_host(urlsplit(plat.opa_url).hostname):
        return False
    for name in {os.environ.get("GOVINGEST_CATALOG", "govingest"), p.spec["source"].get("catalog_name", "partner")}:
        props = catalog_properties(name)
        if props.get("uri") and not _local_host(urlsplit(props["uri"]).hostname):
            return False
        for key in ("warehouse", "warehouse-location"):
            value = props.get(key, "")
            if "://" in value and not _local_store(value):
                return False
        if props.get("s3.endpoint") and not _local_host(urlsplit(props["s3.endpoint"]).hostname):
            return False
    for k, value in p.spec["source"].items():
        if not isinstance(value, str):
            continue
        if "://" in value:
            u = urlsplit(value)
            if not (u.scheme == "file" and not u.netloc) and not _local_host(u.hostname):
                return False
        if k == "host" and not value.startswith("${") and not _local_host(value):
            return False
    return True


def _cloud_configuration(p: Pipeline, plat: Platform) -> bool:
    """Reject unresolved runtime configuration; this is not provider-side evidence."""
    source = p.spec["source"]
    catalogue = catalog_properties(os.environ.get("GOVINGEST_CATALOG", "govingest"))
    required = [plat.opa_url, catalogue.get("uri"), catalogue.get("warehouse"),
                os.environ.get("GOVINGEST_WORKLOAD_IDENTITY")]
    if p.pattern in {"P3", "P4"}:
        required.append(plat.kafka.get("bootstrap.servers"))
    if p.pattern == "P1":
        required.append(source.get("location"))
    if p.pattern == "P2":
        required.extend(source.get(k) for k in ("endpoint", "ids_endpoint", "token_url"))
    if p.pattern == "P4":
        required.extend(source.get(k) for k in ("host", "port", "database"))
    if p.pattern == "P5":
        partner = catalog_properties(source.get("catalog_name", "partner"))
        required.extend(partner.get(k) for k in ("uri", "warehouse"))
    required.extend(_zones(plat).values())
    return all(isinstance(value, str) and value.strip() and "${" not in value for value in required)


def require(p: Pipeline, plat: Platform, *, root: Path = ROOT, now: dt.datetime | None = None) -> dict:
    """Validate the location contract before any payload, DB, broker or object-store access."""
    allowed = set(json.loads((REPO_ROOT / "policies/data/platform/data.json").read_text())["allowed_regions"])
    approved = allowed & set(p.spec.get("regions", []))
    if not plat.region or plat.region not in approved:
        raise ResidencyDenied("T7: region is absent or not approved")
    if plat.region == "local":
        try:
            if not _local_configuration(p, plat):
                raise ResidencyDenied("T7: local mode is restricted to synthetic local endpoints")
        except (ValueError, ProgrammingError) as exc:
            raise ResidencyDenied("T7: local endpoint configuration is invalid") from exc
        return {"kind": "synthetic-local", "region": "local"}
    try:
        if not _cloud_configuration(p, plat):
            raise ResidencyDenied("T7: incomplete or unresolved cloud runtime configuration")
        # No unsigned JSON fallback. The issuer's public key is provisioned independently.
        if Path(p.id).name != p.id or p.id in (".", ".."):
            raise ResidencyDenied("T7: invalid pipeline identity")
        witness_file = root / f"{p.id}.json"
        if witness_file.stat().st_size > MAX_BYTES:
            raise ResidencyDenied("T7: witness too large")
        witness = json.loads(witness_file.read_bytes())
        claims = witness["claims"]
        payload = _json_bytes(claims)
        key = load_pem_public_key((root / "public.pem").read_bytes())
        if not isinstance(key, Ed25519PublicKey):
            raise ResidencyDenied("T7: unsupported witness trust key")
        key.verify(base64.b64decode(witness["signature"], validate=True), payload)
        current = (now or dt.datetime.now(dt.timezone.utc)).timestamp()
        issued, expires = claims["issued_at"], claims["expires_at"]
        if (type(issued) is not int or type(expires) is not int or issued > current
                or expires <= current or expires - issued > MAX_AGE_SECONDS or expires <= issued):
            raise ResidencyDenied("T7: witness is stale or has invalid validity interval")
        if (claims["pipeline_id"] != p.id or claims["region"] != plat.region
                or claims["binding"] != binding(p, plat)
                or not os.environ.get("GOVINGEST_WORKLOAD_IDENTITY")):
            raise ResidencyDenied("T7: witness is not bound to this deployment and pipeline")
        resources = claims["resources"]
        if (not isinstance(resources, dict) or set(resources) != REQUIRED_RESOURCES
                or any(not isinstance(r, dict) or not isinstance(r.get("id"), str) or not r["id"]
                       or r.get("region") not in (approved - {"local"}) for r in resources.values())):
            raise ResidencyDenied("T7: resource location evidence is incomplete or not approved")
        return {"kind": "signed-deployment-witness", "region": plat.region,
                "witness_sha256": hashlib.sha256(payload).hexdigest(), "expires_at": expires}
    except ResidencyDenied:
        raise
    except (OSError, ValueError, TypeError, KeyError, AttributeError, InvalidSignature, ProgrammingError) as exc:
        # Error details can contain endpoint information; do not store them in denial logs.
        raise ResidencyDenied("T7: independently signed deployment witness is missing or invalid") from exc
