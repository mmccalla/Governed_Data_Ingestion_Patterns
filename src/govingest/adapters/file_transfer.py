"""AQ1 File Transfer Adapter (pattern P1): SFTP or an object store (s3://, gs://, az://, file://)."""
from __future__ import annotations

import csv
import gzip
import hashlib
import io
from fnmatch import fnmatch

from ..sources import open_source
from . import Acquired, Parsed, Payload

INDEPENDENT_PAYLOADS = True             # one bad file does not stop the other files (runner._good_payloads)


def acquire(ctx) -> Acquired:
    kit, src = ctx.pipeline.kit, ctx.pipeline.spec["source"]
    refs = {"credential": src.get("secret_ref"), "host_key": src.get("host_key_ref")}
    fs = open_source(src["location"], lambda name: ctx.secret(refs[name]))
    try:
        manifest: dict = dict(ctx.position or {})
        seen_hashes = set(manifest.values())
        keys = fs.list(kit["file_pattern"])
        present = set(keys)
        payloads = []
        for key in (k for k in keys if fnmatch(k.rsplit("/", 1)[-1], kit["file_pattern"])):
            if kit.get("completion_signal") == "control_file" and _ctl(key) not in present:
                continue                               # incomplete: no control file (kit step K2)
            data = fs.read(key)
            digest = hashlib.sha256(data).hexdigest()
            if manifest.get(key) == digest or digest in seen_hashes:
                continue                               # same file or same content under a new name
            payloads.append(Payload(name=key, data=data, meta={"source_key": key, "source_sha256": digest}))
            manifest[key] = digest
            seen_hashes.add(digest)
        return Acquired(payloads=payloads, new_position=manifest)
    finally:
        fs.close()


def _ctl(key: str) -> str:
    folder, _, name = key.rpartition("/")
    return (folder + "/" if folder else "") + name.split(".")[0] + ".ctl"


def parse(ctx, payload_name: str, data: bytes) -> Parsed:
    text = gzip.decompress(data).decode("utf-8") if payload_name.endswith(".gz") else data.decode("utf-8")
    lines = text.splitlines()
    trailer = ctx.pipeline.kit.get("trailer_prefix", "TRAILER")
    control = None
    if lines and lines[-1].startswith(trailer + ","):
        control = int(lines[-1].split(",")[1])
        lines = lines[:-1]
    records = list(csv.DictReader(io.StringIO("\n".join(lines))))
    return Parsed(records=records, control_total=control)
