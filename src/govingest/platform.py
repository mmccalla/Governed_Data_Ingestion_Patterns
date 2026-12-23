"""Platform services from environment configuration. One container image runs on a laptop (kind) and in
GKE, EKS or AKS. Only the environment changes (twelve-factor configuration).

Variable                     Example (local kind)                         Example (cloud)
GOVINGEST_STORE_URL          s3://govingest                               gs://acme-govingest, az://acct/govingest
GOVINGEST_<ZONE>_URL         s3://govingest-landing (optional, per zone)  s3://acme-landing (Object Lock bucket)
AWS_ENDPOINT_URL             http://minio.govingest:9000                  (not set: real AWS endpoint)
GOVINGEST_POSITION_DSN       postgresql://govingest@pg-rw.govingest/govingest
GOVINGEST_KAFKA_BOOTSTRAP    platform-kafka-bootstrap.kafka:9092
GOVINGEST_KAFKA_<PROPERTY>   GOVINGEST_KAFKA_SECURITY_PROTOCOL=SSL (librdkafka property, _ for .)
GOVINGEST_SECRETS_DIR        /var/run/secrets/govingest (mounted Kubernetes Secret)
GOVINGEST_OPA_URL            http://opa.govingest:8181
PYICEBERG_CATALOG__GOVINGEST__URI   http://lakekeeper.govingest:8181/catalog   (PyIceberg reads these itself)
"""
from __future__ import annotations

import json
import os
import secrets as _secrets
import time
import uuid
from dataclasses import dataclass, field
from functools import cached_property
from pathlib import Path

import obstore
from obstore.exceptions import AlreadyExistsError, NotFoundError
from obstore.store import LocalStore, from_url

REPO_ROOT = Path(os.environ.get("GOVINGEST_REPO", Path(__file__).resolve().parents[2]))   # /app in the image
ZONES = ("landing", "quarantine", "evidence", "catalogue")


class AlreadyExists(Exception):
    """A write-once object exists already."""


def _open(url: str):
    if url.startswith("file://"):
        return LocalStore(url.removeprefix("file://"), mkdir=True)
    if url.startswith("s3://"):
        config = {"aws_checksum_algorithm": "sha256"}          # Object Lock buckets need a checksum on each PUT
        client = {}
        if endpoint := os.environ.get("AWS_ENDPOINT_URL"):      # MinIO or another S3-compatible store
            config["aws_endpoint"] = endpoint
            client["allow_http"] = endpoint.startswith("http://")
        return from_url(url, config=config, client_options=client or None)  # type: ignore[call-overload]
    return from_url(url)                                         # gs:// and az:// use the provider defaults


class Store:
    """One object zone. Keys are relative to the zone URL."""

    def __init__(self, url: str):
        self.url = url.rstrip("/")
        self._s = _open(self.url)

    def uri(self, key: str) -> str:
        return f"{self.url}/{key}"

    def create(self, key: str, data: bytes) -> str:
        """Write once. The store refuses the write if the key exists (S3 If-None-Match, GCS generation 0,
        Azure If-None-Match). With bucket retention (Object Lock, GCS retention lock, Azure immutability)
        nobody can delete or change the object during the retention period."""
        try:
            obstore.put(self._s, key, data, mode="create")
        except AlreadyExistsError as e:
            raise AlreadyExists(self.uri(key)) from e
        return self.uri(key)

    def put(self, key: str, data: bytes) -> str:
        obstore.put(self._s, key, data)
        return self.uri(key)

    def get(self, key: str) -> bytes:
        return bytes(obstore.get(self._s, key).bytes())

    def get_uri(self, uri: str) -> bytes:
        if not uri.startswith(self.url + "/"):
            raise ValueError(f"{uri} is not in {self.url}")
        return self.get(uri[len(self.url) + 1:])

    def exists(self, key: str) -> bool:
        try:
            obstore.head(self._s, key)
            return True
        except (NotFoundError, FileNotFoundError):
            return False

    def list(self, prefix: str = "") -> list[str]:
        return sorted(m["path"] for batch in obstore.list(self._s, prefix or None) for m in batch)

    def delete(self, key: str) -> None:
        obstore.delete(self._s, key)


@dataclass
class Platform:
    store_url: str
    position_dsn: str
    secrets_dir: Path
    kafka: dict = field(default_factory=dict)
    opa_url: str | None = None
    namespace: str = "ingest.local"
    region: str = "local"
    topic_prefix: str = ""

    def topic(self, name: str) -> str:
        """Kafka topic name. A prefix separates environments or test runs that share one cluster."""
        return self.topic_prefix + name

    @classmethod
    def from_env(cls) -> "Platform":
        env = os.environ
        if "GOVINGEST_STORE_URL" not in env or "GOVINGEST_POSITION_DSN" not in env:
            raise RuntimeError("set GOVINGEST_STORE_URL and GOVINGEST_POSITION_DSN (see govingest/platform.py)")
        kafka = {k.removeprefix("GOVINGEST_KAFKA_").lower().replace("_", "."): v
                 for k, v in env.items() if k.startswith("GOVINGEST_KAFKA_") and k != "GOVINGEST_KAFKA_BOOTSTRAP"}
        if b := env.get("GOVINGEST_KAFKA_BOOTSTRAP"):
            kafka["bootstrap.servers"] = b
        return cls(store_url=env["GOVINGEST_STORE_URL"], position_dsn=env["GOVINGEST_POSITION_DSN"],
                   secrets_dir=Path(env.get("GOVINGEST_SECRETS_DIR", "/var/run/secrets/govingest")),
                   kafka=kafka, opa_url=env.get("GOVINGEST_OPA_URL"),
                   namespace=env.get("GOVINGEST_NAMESPACE", "ingest.local"), region=env.get("GOVINGEST_REGION",
                       "local"),
                   topic_prefix=env.get("GOVINGEST_TOPIC_PREFIX", ""))

    def zone(self, name: str) -> Store:
        return self._zones[name]

    @cached_property
    def _zones(self) -> dict[str, Store]:
        return {z: Store(os.environ.get(f"GOVINGEST_{z.upper()}_URL", f"{self.store_url.rstrip('/')}/{z}")) for z in
            ZONES}

    @property
    def landing(self) -> Store: return self.zone("landing")
    @property
    def quarantine(self) -> Store: return self.zone("quarantine")
    @property
    def evidence(self) -> Store: return self.zone("evidence")
    @property
    def catalogue(self) -> Store: return self.zone("catalogue")


def catalog_properties(name: str) -> dict:
    """PyIceberg catalogue properties from PYICEBERG_CATALOG__<NAME>__<KEY> variables, read at call time.
    The rule is the PyIceberg rule: '__' between parts gives '.', and '_' gives '-'
    (PYICEBERG_CATALOG__GOVINGEST__S3__ACCESS_KEY_ID is s3.access-key-id)."""
    prefix = f"PYICEBERG_CATALOG__{name.upper()}__"
    return {k[len(prefix):].lower().replace("__", ".").replace("_", "-"): v
            for k, v in os.environ.items() if k.startswith(prefix)}


def _catalog_token() -> str | None:
    """Read a projected Kubernetes ServiceAccount token when the platform mounts one."""
    path = os.environ.get("GOVINGEST_LAKEKEEPER_TOKEN_FILE",
                          "/var/run/secrets/kubernetes.io/serviceaccount/token")
    try:
        token = Path(path).read_text().strip()
    except OSError:
        return None
    return token or None


def load_iceberg_catalog(name: str):
    from pyiceberg.catalog import load_catalog
    props = catalog_properties(name)
    if props.get("type") == "rest" and "token" not in props:
        token = _catalog_token()
        if token:
            props["token"] = token
    return load_catalog(name, **props)


def uuid7() -> str:
    """UUID version 7 (time ordered). OpenLineage requires a UUID run ID (Section 9.2)."""
    ms = int(time.time() * 1000)
    rand = int.from_bytes(_secrets.token_bytes(10), "big")
    value = (ms & ((1 << 48) - 1)) << 80 | (0x7 << 76) | ((rand >> 62) & 0xFFF) << 64 | (0b10 << 62) | (rand & ((1 <<
        62) - 1))
    return str(uuid.UUID(int=value))


def utcnow() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def to_json(obj) -> bytes:
    return json.dumps(obj, indent=2, default=str).encode()
