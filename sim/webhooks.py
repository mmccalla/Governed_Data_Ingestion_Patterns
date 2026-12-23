"""Payment service provider simulator for pattern P3: signed CloudEvents webhooks."""
from __future__ import annotations

import hashlib
import hmac
import json
import time

import requests


def event(event_id: str, order_id: str, etype: str, amount: str, t: str, **extra) -> dict:
    return {"specversion": "1.0", "id": event_id, "source": "urn:psp:example", "type": etype, "time": t,
            "datacontenttype": "application/json",
            "data": {"order_id": order_id, "payment_id": f"pay_{order_id}", "amount": amount,
                     "currency": "GBP", **extra}}


def headers(secret: str, body: bytes, ts: int | None = None) -> dict:
    ts = int(time.time()) if ts is None else ts
    sig = "v1=" + hmac.new(secret.encode(), f"{ts}.".encode() + body, hashlib.sha256).hexdigest()
    return {"X-Webhook-Timestamp": str(ts), "X-Webhook-Signature": sig, "Content-Type": "application/cloudevents+json"}


def send(url: str, secret: str, ev: dict, ts: int | None = None) -> int:
    body = json.dumps(ev).encode()
    return requests.post(url, data=body, headers=headers(secret, body, ts), timeout=10).status_code
