"""AQ1 File Transfer Adapter (pattern P1).

Local form: a directory. Production form: the same logic over SFTP or an object store (fsspec URL)."""
from __future__ import annotations

import csv
import fnmatch
import gzip
import hashlib
import io
from pathlib import Path

from . import Acquired, Parsed, Payload


def acquire(ctx) -> Acquired:
    kit = ctx.pipeline.kit
    root = Path(ctx.pipeline.spec["source"]["location"])
    manifest: dict = dict(ctx.position or {})
    seen_hashes = set(manifest.values())
    payloads = []
    for path in sorted(p for p in root.rglob("*") if p.is_file() and fnmatch.fnmatch(p.name, kit["file_pattern"])):
        key = str(path.relative_to(root))
        if kit.get("completion_signal") == "control_file" and not _ctl(path).exists():
            continue                                   # incomplete: no control file (kit step K2)
        data = path.read_bytes()
        digest = hashlib.sha256(data).hexdigest()
        if manifest.get(key) == digest or digest in seen_hashes:
            continue                                   # same file or same content under a new name
        payloads.append(Payload(name=key, data=data, meta={"source_key": key, "source_sha256": digest}))
        manifest[key] = digest
        seen_hashes.add(digest)
    return Acquired(payloads=payloads, new_position=manifest)


def _ctl(path: Path) -> Path:
    stem = path.name.split(".")[0]
    return path.with_name(stem + ".ctl")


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
