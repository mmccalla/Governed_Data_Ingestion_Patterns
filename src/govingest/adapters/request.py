"""AQ2 Request Adapter (pattern P2): OAuth client credentials, cursor pages, watermark window, rate limits."""
from __future__ import annotations

import datetime as dt
import email.utils
import json
import random
import time

import requests

from . import Acquired, Parsed, Payload


class TokenRefused(Exception):
    pass


def retry_after_delay(value: str | None, fallback: float) -> float:
    """Parse Retry-After as seconds or as an HTTP-date (RFC 9110 Section 10.2.3). Clamp to 0..60."""
    if not value:
        delay = fallback
    else:
        try:
            delay = float(value)
        except (TypeError, ValueError):
            try:
                when = email.utils.parsedate_to_datetime(value)
                if when.tzinfo is None:
                    when = when.replace(tzinfo=dt.timezone.utc)
                delay = (when - dt.datetime.now(dt.timezone.utc)).total_seconds()
            except (TypeError, ValueError, OverflowError):
                delay = fallback
    return min(60.0, max(0.0, delay))


class Client:
    def __init__(self, ctx):
        self.kit = ctx.pipeline.kit
        self.src = ctx.pipeline.spec["source"]
        self.secret = ctx.secret(self.src["secret_ref"])
        self.session = requests.Session()
        self.token: str | None = None
        self.refreshed = False
        self.min_interval = 60.0 / self.kit.get("max_requests_per_minute", 60)
        self.last_call = 0.0

    def _get_token(self) -> str:
        r = self.session.post(self.src["token_url"], data={"grant_type": "client_credentials",
                              "client_id": self.src["client_id"], "client_secret": self.secret}, timeout=30)
        if r.status_code != 200:
            raise TokenRefused(f"token endpoint returned {r.status_code}")
        return r.json()["access_token"]

    def get(self, url: str, params: dict | None = None, attempt: int = 0) -> requests.Response:
        if self.token is None:
            self.token = self._get_token()
        wait = self.min_interval - (time.monotonic() - self.last_call)
        if wait > 0:
            time.sleep(wait)
        self.last_call = time.monotonic()
        r = self.session.get(url, params=params, headers={"Authorization": f"Bearer {self.token}"}, timeout=60)
        if r.status_code == 401:
            if self.refreshed:                     # D8: one refresh only, then stop the run
                raise TokenRefused("401 after token refresh")
            self.refreshed = True
            self.token = self._get_token()
            return self.get(url, params, attempt)
        if r.status_code in (429, 503):
            if attempt >= self.kit.get("max_retries", 5):
                r.raise_for_status()
            fallback = random.uniform(0, min(30, 0.5 * 2 ** attempt))  # nosec B311
            delay = retry_after_delay(r.headers.get("Retry-After"), fallback)
            time.sleep(delay)                      # RFC 9110 Retry-After, else exponential backoff with full jitter
            return self.get(url, params, attempt + 1)
        r.raise_for_status()
        self.refreshed = False                     # a later page can refresh an expired token once
        return r


def acquire(ctx) -> Acquired:
    pos = ctx.pipeline.spec["position"]
    kit = ctx.pipeline.kit
    now = dt.datetime.now(dt.timezone.utc)
    start = dt.datetime.fromisoformat(ctx.position) if ctx.position else dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
    start -= dt.timedelta(minutes=pos.get("overlap_minutes", 0))
    end = now - dt.timedelta(minutes=pos.get("commit_delay_minutes", 0))
    c = Client(ctx)
    url = ctx.pipeline.spec["source"]["endpoint"]
    params = {"updated_from": start.isoformat(), "updated_to": end.isoformat(), "limit": kit.get("page_size", 500)}
    payloads, total, page = [], None, 0
    while True:
        r = c.get(url, params)
        body = r.json()
        total = body.get("total", total)
        page += 1
        payloads.append(Payload(name=f"page-{page:04d}.json", data=r.content,
                                meta={"request": {"url": url, "params": dict(params)}, "status": r.status_code}))
        if not body.get("next_cursor"):
            break
        params = {"cursor": body["next_cursor"], "limit": kit.get("page_size", 500)}
    keyset = None
    if kit.get("key_comparison"):
        ids = c.get(ctx.pipeline.spec["source"]["ids_endpoint"]).json()["ids"]
        keyset = [(i,) for i in ids]
    return Acquired(payloads=payloads, new_position=end.isoformat(), control_total=total, keyset=keyset)


def parse(ctx, payload_name: str, data: bytes) -> Parsed:
    return Parsed(records=json.loads(data)["data"])
