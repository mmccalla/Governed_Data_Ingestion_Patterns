"""AQ3 Event Receiver (pattern P3): HMAC check, durable Kafka write, then acknowledgement (D10).

ThreadingHTTPServer is for reference workloads behind a TLS ingress gateway. It is not a public edge."""
from __future__ import annotations

import hashlib
import hmac
import json
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from ..buffer import BufferUnavailable, Topic, offset_count
from . import Acquired, Parsed, Payload, split_skipped


def verify(secret: str, timestamp: str, body: bytes, signature: str, tolerance: int,
           now: float | None = None) -> str | None:
    """Return None when valid, or a reason code. Signed string: '{timestamp}.{body}' (HMAC-SHA256)."""
    try:
        ts = int(timestamp)
    except (TypeError, ValueError):
        return "bad_timestamp"
    if abs((now or time.time()) - ts) > tolerance:
        return "timestamp_outside_tolerance"
    expected = "v1=" + hmac.new(secret.encode(), f"{ts}.".encode() + body, hashlib.sha256).hexdigest()
    return None if hmac.compare_digest(expected.encode(), (signature or "").encode()) else "bad_signature"


def _cloudevents_error(event) -> str | None:
    if not isinstance(event, dict):
        return "not_object"
    for attr in ("id", "source", "specversion", "type"):
        value = event.get(attr)
        if not isinstance(value, str) or not value:
            return f"missing_{attr}"
    if event.get("specversion") != "1.0":
        return "bad_specversion"
    if not isinstance(event.get("data", {}), dict):
        return "bad_data"
    return None


def receive(topic: Topic, secrets: list[str], tolerance: int, headers: dict, body: bytes,
            partition_key: str | None = None) -> tuple[int, str]:
    """Handle one webhook request. Two secrets are valid during rotation (D11). The Kafka message key is the
    partition key (for example order_id), so the events of one key stay in order on one partition (D14).
    Header names are case-insensitive (RFC 9110 Section 5.1, RFC 9113 Section 8.2)."""
    headers = {k.lower(): v for k, v in headers.items()}
    reasons = [verify(s, headers.get("x-webhook-timestamp") or "", body, headers.get("x-webhook-signature") or "",
                      tolerance) for s in secrets]
    if all(reasons):
        return 401, reasons[0] or "bad_signature"
    try:
        event = json.loads(body)
    except json.JSONDecodeError:
        return 400, "not_json"
    reason = _cloudevents_error(event)
    if reason:
        return 400, reason
    key = event.get("data", {}).get(partition_key) if partition_key and isinstance(event, dict) else None
    topic.append({"received_at": time.time(), "event": event, "event_source": event.get("source")},
                 key=str(key) if key is not None else None)
    return 202, "accepted"                                   # only after acks=all from the broker


MAX_BODY = 1 << 20                                           # 1 MiB: refuse larger requests before reading them


def serve(topic: Topic, secrets: list[str] | Callable[[], list[str]], tolerance: int, port: int,
          partition_key: str | None = None, host: str = "127.0.0.1",
          endpoint_path: str = "/hooks/payments", admit: Callable[[], None] | None = None) -> ThreadingHTTPServer:
    """Start the reference webhook receiver. Place it behind a TLS ingress gateway.
    When secrets is a function, each request reads them again, so a rotation needs no restart (D11)."""
    class Handler(BaseHTTPRequestHandler):
        def setup(self):
            super().setup()
            self.connection.settimeout(10.0)

        def do_GET(self):
            # /livez: the process answers. /healthz: the receiver can also accept data. A failed location check
            # must stop the traffic, but a restart cannot correct it.
            ok = self.path in ("/livez", "/healthz")
            if self.path == "/healthz" and admit is not None:
                try:
                    admit()
                except (ValueError, OSError):
                    self.send_response(503)
                    self.end_headers()
                    return
            self.send_response(200 if ok else 404)
            self.end_headers()

        def do_POST(self):
            if self.path != endpoint_path:
                self.send_response(404)
                self.end_headers()
                return
            if admit is not None:
                try:
                    admit()
                except (ValueError, OSError):
                    self.send_response(503)
                    self.end_headers()
                    return
            try:
                length = int(self.headers.get("Content-Length"))
            except (TypeError, ValueError):
                self.send_response(400)
                self.end_headers()
                return
            if length < 0:
                self.send_response(400)
                self.end_headers()
                return
            if length > MAX_BODY:
                self.send_response(413)
                self.end_headers()
                return
            body = self.rfile.read(length)
            try:
                if admit is not None:
                    admit()
                current = secrets() if callable(secrets) else secrets
                status, msg = receive(topic, current, tolerance, dict(self.headers), body, partition_key)
            except (ValueError, OSError):
                status, msg = 503, "admission_unavailable"
            except BufferUnavailable:
                status, msg = 503, "buffer_unavailable"         # no 2xx, so the provider retries
            self.send_response(status)
            self.end_headers()
            self.wfile.write(msg.encode())

        def log_message(self, *a):
            pass
    return ThreadingHTTPServer((host, port), Handler)


def acquire(ctx) -> Acquired:
    topic = Topic(ctx.plat.kafka, ctx.plat.topic(ctx.pipeline.kit["topic"]))
    rows, new_pos = topic.read(ctx.position, ctx.pipeline.kit.get("max_batch_events", 50_000))
    total = offset_count(topic.start_offsets, new_pos)
    rows, skipped = split_skipped(rows, ctx.skip)
    if not rows:
        return Acquired(payloads=[], new_position=new_pos, control_total=total, skipped=skipped)
    lines = []
    for r in rows:
        value = r["value"]
        event = value["event"] if isinstance(value, dict) and "event" in value else {"__malformed__": value}
        lines.append(json.dumps({"partition": r["partition"], "offset": r["offset"], "value": event}))
    data = "\n".join(lines).encode()
    return Acquired(payloads=[Payload(name=f"events-{_span(ctx.position, new_pos)}.jsonl", data=data,
                                      meta={"offsets_from": ctx.position or {}, "offsets_to": new_pos})],
                    new_position=new_pos, control_total=total, skipped=skipped)


def _span(old, new) -> str:
    return "_".join(f"p{p}-{(old or {}).get(p, 0)}-{o}" for p, o in sorted(new.items()))


def parse(ctx, payload_name: str, data: bytes) -> Parsed:
    out, invalid = [], []
    for line in data.decode().splitlines():
        try:
            ev = json.loads(line)                     # CloudEvents structured mode
        except json.JSONDecodeError:
            invalid.append(({"raw": line}, ["malformed_json"]))
            continue
        at = None
        if isinstance(ev, dict) and {"partition", "offset", "value"} == set(ev):
            at, ev = f"{ev['partition']}:{ev['offset']}", ev["value"]
        if not isinstance(ev, dict) or "__malformed__" in ev:
            invalid.append((ev if isinstance(ev, dict) else {"raw": ev}, ["malformed_event"]))
            continue
        missing = [name for name in ("id", "type", "time") if not ev.get(name)]
        if missing:
            invalid.append((ev, [f"missing_{name}" for name in missing]))
            continue
        data_obj = ev.get("data", {})
        if not isinstance(data_obj, dict):
            invalid.append((ev, ["bad_data"]))
            continue
        rec = {**data_obj, "event_id": ev["id"], "event_type": ev["type"], "event_time": ev["time"],
               "_at": at}
        out.append(rec)
    return Parsed(records=out, invalid_records=invalid)
