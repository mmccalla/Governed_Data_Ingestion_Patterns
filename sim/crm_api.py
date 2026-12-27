"""Mock CRM REST API for pattern P2: OAuth client credentials, cursor pages, watermark filter, 429 and 401 faults."""
from __future__ import annotations

import base64
import datetime as dt
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

CLIENT_ID, CLIENT_SECRET = "govingest-crm-reader", os.environ.get("SIM_CRM_CLIENT_SECRET", "local-dev-secret")


class CrmState:
    def __init__(self):
        self.accounts: dict[str, dict] = {}
        self.tokens: set[str] = set()
        self.faults = {"429_once": False, "expire_tokens_once": False, "refuse_tokens": False}
        self.calls: list[str] = []
        self.lock = threading.Lock()

    def upsert(self, account_id: str, **fields):
        now = dt.datetime.now(dt.timezone.utc).isoformat()
        with self.lock:
            rec = self.accounts.get(account_id, {"account_id": account_id})
            rec.update(fields, updated_at=fields.get("updated_at", now))
            self.accounts[account_id] = rec

    def delete(self, account_id: str):
        with self.lock:
            self.accounts.pop(account_id, None)


def make_server(state: CrmState, port: int = 0, host: str = "127.0.0.1") -> ThreadingHTTPServer:
    class H(BaseHTTPRequestHandler):
        def _send(self, code, body=None, headers=None):
            self.send_response(code)
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            if body is not None:
                self.wfile.write(json.dumps(body).encode())

        def do_POST(self):
            state.calls.append("POST " + self.path)
            form = parse_qs(self.rfile.read(int(self.headers.get("Content-Length", 0))).decode())
            if state.faults["refuse_tokens"] or form.get("client_secret", [""])[0] != CLIENT_SECRET:
                return self._send(401, {"error": "invalid_client"})
            token = base64.b16encode(dt.datetime.now().isoformat().encode()).decode()[-24:] + str(len(state.tokens))
            state.tokens.add(token)
            self._send(200, {"access_token": token, "token_type": "Bearer", "expires_in": 3600})  # nosec B105

        def do_GET(self):
            state.calls.append("GET " + self.path)
            token = self.headers.get("Authorization", "").removeprefix("Bearer ")
            if state.faults["expire_tokens_once"]:
                state.faults["expire_tokens_once"] = False
                state.tokens.clear()
            if token not in state.tokens:
                return self._send(401, {"error": "invalid_token"}, {"WWW-Authenticate": 'Bearer error="invalid_token"'})
            if state.faults["429_once"]:
                state.faults["429_once"] = False
                return self._send(429, {"error": "rate_limited"}, {"Retry-After": "1"})
            u = urlparse(self.path)
            q = {k: v[0] for k, v in parse_qs(u.query).items()}
            if u.path == "/v2/accounts/ids":
                return self._send(200, {"ids": sorted(state.accounts)})
            if u.path != "/v2/accounts":
                return self._send(404, {"error": "not_found"})
            limit = int(q.get("limit", 100))
            if "cursor" in q:
                c = json.loads(base64.urlsafe_b64decode(q["cursor"]))
                lo, hi, offset = c["from"], c["to"], c["offset"]
            else:
                lo, hi, offset = q["updated_from"], q["updated_to"], 0
            lo_t, hi_t = dt.datetime.fromisoformat(lo), dt.datetime.fromisoformat(hi)
            with state.lock:
                rows = sorted((r for r in state.accounts.values()
                               if lo_t <= dt.datetime.fromisoformat(r["updated_at"]) < hi_t),
                              key=lambda r: (r["updated_at"], r["account_id"]))
            page = rows[offset:offset + limit]
            nxt = None
            if offset + limit < len(rows):
                payload = json.dumps({"from": lo, "to": hi, "offset": offset + limit}).encode()
                nxt = base64.urlsafe_b64encode(payload).decode()
            self._send(200, {"data": page, "total": len(rows), "next_cursor": nxt})

        def log_message(self, *a):
            pass

    return ThreadingHTTPServer((host, port), H)


def start(state: CrmState) -> tuple[ThreadingHTTPServer, str]:
    srv = make_server(state)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"
