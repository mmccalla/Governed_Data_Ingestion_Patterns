"""AQ3 Event Receiver (pattern P3): HMAC check, durable buffer write, then acknowledgement (D10)."""
from __future__ import annotations

import hashlib
import hmac
import json
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from ..buffer import Topic
from . import Acquired, Parsed, Payload


def verify(secret: str, timestamp: str, body: bytes, signature: str, tolerance: int, now: float | None = None) -> str | None:
    """Return None when valid, or a reason code. Signed string: '{timestamp}.{body}' (HMAC-SHA256)."""
    try:
        ts = int(timestamp)
    except (TypeError, ValueError):
        return "bad_timestamp"
    if abs((now or time.time()) - ts) > tolerance:
        return "timestamp_outside_tolerance"
    expected = "v1=" + hmac.new(secret.encode(), f"{ts}.".encode() + body, hashlib.sha256).hexdigest()
    return None if hmac.compare_digest(expected, signature or "") else "bad_signature"


def receive(topic: Topic, secrets: list[str], tolerance: int, headers: dict, body: bytes) -> tuple[int, str]:
    """Handle one webhook request. Two secrets are valid during rotation (D11)."""
    reasons = [verify(s, headers.get("X-Webhook-Timestamp"), body, headers.get("X-Webhook-Signature"), tolerance) for s in secrets]
    if all(reasons):
        return 401, reasons[0]
    try:
        event = json.loads(body)
    except json.JSONDecodeError:
        return 400, "not_json"
    topic.append({"received_at": time.time(), "event": event})   # returns after fsync
    return 202, "accepted"


def serve(topic: Topic, secrets: list[str], tolerance: int, port: int) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            try:
                status, msg = receive(topic, secrets, tolerance, dict(self.headers), body)
            except OSError:
                status, msg = 503, "buffer_unavailable"         # no 2xx, so the provider retries
            self.send_response(status)
            self.end_headers()
            self.wfile.write(msg.encode())

        def log_message(self, *a):
            pass
    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


def acquire(ctx) -> Acquired:
    topic = Topic(ctx.ws, ctx.pipeline.kit["topic"])
    start = ctx.position or 0
    rows = topic.read(start, ctx.pipeline.kit.get("max_batch_events", 50_000))
    if not rows:
        return Acquired(payloads=[], new_position=start, control_total=0)
    data = "\n".join(json.dumps(r[1]["event"]) for r in rows).encode()
    return Acquired(payloads=[Payload(name=f"events-{rows[0][0]}-{rows[-1][0]}.jsonl", data=data,
                                      meta={"first_offset": rows[0][0], "last_offset": rows[-1][0]})],
                    new_position=rows[-1][0] + 1, control_total=len(rows))


def parse(ctx, payload_name: str, data: bytes) -> Parsed:
    out = []
    for line in data.decode().splitlines():
        ev = json.loads(line)                     # CloudEvents structured mode
        out.append({"event_id": ev["id"], "event_type": ev["type"], "event_time": ev["time"], **ev.get("data", {})})
    return Parsed(records=out)
