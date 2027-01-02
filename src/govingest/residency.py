"""Location admission (T7, D31): no approved location, no data access.

The deployment reads the location of each item from the cloud provider and writes a record. Each run reads the
bucket locations again. The platform examines itself, so this is not independent proof. Local mode is for
synthetic data only."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
from pathlib import Path
from urllib.parse import urlsplit

import requests
from psycopg import ProgrammingError
from psycopg.conninfo import conninfo_to_dict

from .platform import REPO_ROOT, ZONES, Platform, catalog_properties, utcnow
from .policy import bundle_digest
from .spec import Pipeline

RECORD = Path("/var/run/govingest/locations/locations.json")
MAX_BYTES = 65536
ITEMS = frozenset({
    "compute", "buffer", "landing", "quarantine", "warehouse", "catalogue",
    "evidence", "position", "secrets", "logs", "backups",
})
METADATA_TOKEN = "http://169.254.169.254/computeMetadata/v1/instance/service-accounts/default/token"  # nosec B105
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


def stream_identity(p: Pipeline, plat: Platform) -> str | None:
    """A Kafka position only has meaning in the stream that supplied it."""
    if p.pattern not in {"P3", "P4"}:
        return None
    source = {k: v for k, v in p.spec["source"].items() if k not in {"secret_ref", "next_secret_ref"}}
    return hashlib.sha256(_json_bytes([plat.kafka.get("bootstrap.servers"), plat.topic(p.kit["topic"]),
                                       source, p.target["table"]])).hexdigest()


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
        "stream": stream_identity(p, plat),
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
    endpoints = [plat.opa_url, catalogue.get("uri")]
    if p.pattern == "P1":
        endpoints.append(source.get("location"))
    if p.pattern == "P2":
        endpoints.extend(source.get(k) for k in ("endpoint", "ids_endpoint", "token_url"))
    if p.pattern == "P4" and not _in_cluster(source.get("host")):
        return False
    if p.pattern == "P5":
        endpoints.append(partner.get("uri"))
    if any(not url or not _in_cluster(urlsplit(url).hostname) for url in endpoints):
        return False
    if catalogue.get("warehouse") != "govingest" or (p.pattern == "P5" and partner.get("warehouse") != "partner"):
        return False
    required.extend(_zones(plat).values())
    return all(isinstance(value, str) and value.strip() and "${" not in value for value in required)


def _in_cluster(host: str | None) -> bool:
    """A service in the cluster keeps its data on the disks that the deployment check examined."""
    return bool(host) and str(host).removesuffix(".cluster.local").removesuffix(".svc").endswith(".govingest")


def _record(p: Pipeline, plat: Platform, approved: set[str]) -> tuple[dict, bytes]:
    """The locations that the deployment read from the provider (deploy/app/check-locations.py). It is not signed:
    the platform examines itself (D31). A record that does not agree with the configuration is not a proof."""
    if not _cloud_configuration(p, plat):
        raise ResidencyDenied("T7: incomplete or unresolved cloud runtime configuration")
    if RECORD.stat().st_size > MAX_BYTES:
        raise ResidencyDenied("T7: the location record is too large")
    body = RECORD.read_bytes()
    record = json.loads(body)
    checked = dt.datetime.fromisoformat(record["checked_at"])
    age = (dt.datetime.now(dt.timezone.utc) - checked).total_seconds()
    if age < 0:
        raise ResidencyDenied("T7: future deployment record")
    items = record["items"]
    if (record["region"] != plat.region or set(items) != ITEMS
            or any(not i["id"] or i["region"] != plat.region for i in items.values())):
        raise ResidencyDenied("T7: the location record is not complete or a location is not approved")
    if any(items[zone]["id"] != "://".join(urlsplit(url)[:2]) for zone, url in _zones(plat).items()):
        raise ResidencyDenied("T7: the location record names different buckets")
    database = conninfo_to_dict(plat.position_dsn)
    brokers = [urlsplit("//" + b).hostname for b in (plat.kafka.get("bootstrap.servers") or "").split(",") if b]
    if (database.get("hostaddr") or not all(_in_cluster(h) for h in str(database.get("host") or "").split(","))
            or not all(_in_cluster(b) for b in brokers)):
        raise ResidencyDenied("T7: the location record does not cover a service outside the cluster")
    return record, body


def require(p: Pipeline, plat: Platform) -> dict:
    """Examine the location record before any payload, database, broker or object store access. No network call."""
    return _admit(p, plat)[0]


def observe(p: Pipeline, plat: Platform) -> dict:
    """require(), and read the location of each bucket from the provider again: a bucket can move (D31)."""
    receipt, items = _admit(p, plat)
    if receipt["kind"] == "synthetic-local":
        return receipt
    found = {}
    for url, region in sorted({(i["id"], i["region"]) for i in items.values() if "://" in i["id"]}):
        scheme, bucket = url.split("://")
        if scheme not in READERS:
            raise ResidencyDenied(f"T7: no location reader for {scheme}")
        try:
            found[url] = READERS[scheme](bucket)
        except (OSError, ValueError, KeyError) as exc:
            raise ResidencyDenied("T7: the provider did not give a bucket location") from exc
        if found[url] != region:
            raise ResidencyDenied("T7: a bucket is not in the recorded region")
    return {**receipt, "buckets": found, "observed_at": utcnow()}


def _admit(p: Pipeline, plat: Platform) -> tuple[dict, dict]:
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
        return {"kind": "synthetic-local", "region": "local"}, {}
    try:
        record, body = _record(p, plat, approved - {"local"})
        return {"kind": "deployment-record", "region": plat.region, "checked_at": record["checked_at"],
                "record_sha256": hashlib.sha256(body).hexdigest()}, record["items"]
    except ResidencyDenied:
        raise
    except (OSError, ValueError, TypeError, KeyError, AttributeError, ProgrammingError) as exc:
        # Error details can contain endpoint information; do not store them in denial logs.
        raise ResidencyDenied("T7: the location record is absent or damaged") from exc


def _gcs_location(bucket: str) -> str:
    """Ask Google with the identity of the pod. The role roles/storage.bucketViewer gives no access to data."""
    token = requests.get(METADATA_TOKEN, headers={"Metadata-Flavor": "Google"}, timeout=10)
    token.raise_for_status()
    answer = requests.get(f"https://storage.googleapis.com/storage/v1/b/{bucket}", params={"fields": "location"},
                          headers={"Authorization": f"Bearer {token.json()['access_token']}"}, timeout=10)
    answer.raise_for_status()
    return answer.json()["location"].lower()


READERS = {"gs": _gcs_location}       # AWS and Azure have no reader yet, so a run there stops
