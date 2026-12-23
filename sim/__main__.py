"""Source systems for the local end-to-end run (deploy/demo). They stand in for systems outside the platform:
supplier SFTP servers, a SaaS CRM API, a payment provider and a partner that shares an Iceberg table.

python -m sim sftp --port 2222 --root /data --host-key /keys/host_key
python -m sim crm --port 8080 --accounts 1203
python -m sim host-key --private /out/host_key --known-hosts /out/known_hosts --host sftp-suppliers.govingest --port
    2222
python -m sim seed-suppliers --root /data
python -m sim send-webhooks --url http://receiver/hooks/payments --secret-file /secrets/x --count 300
python -m sim seed-partner --rows 300
"""
import argparse
import datetime as dt
import threading
from pathlib import Path


def main() -> None:
    ap = argparse.ArgumentParser(prog="python -m sim")
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("sftp")
    c.add_argument("--port", type=int, default=2222)
    c.add_argument("--root", required=True)
    c.add_argument("--host-key", required=True)
    c = sub.add_parser("crm")
    c.add_argument("--port", type=int, default=8080)
    c.add_argument("--accounts", type=int, default=1203)
    c = sub.add_parser("host-key")
    c.add_argument("--private", required=True)
    c.add_argument("--known-hosts", required=True)
    c.add_argument("--host", required=True)
    c.add_argument("--port", type=int, default=2222)
    c = sub.add_parser("seed-suppliers")
    c.add_argument("--root", required=True)
    c = sub.add_parser("send-webhooks")
    c.add_argument("--url", required=True)
    c.add_argument("--secret-file", required=True)
    c.add_argument("--count", type=int, default=300)
    c = sub.add_parser("seed-partner")
    c.add_argument("--rows", type=int, default=300)
    c = sub.add_parser("send-invalid-webhooks", help="Gap 2: send invalid webhooks for reject test")
    c.add_argument("--url", required=True)
    c.add_argument("--secret-file", required=True)
    c.add_argument("--count", type=int, default=5)
    a = ap.parse_args()

    if a.cmd == "host-key":
        import asyncssh
        key = asyncssh.generate_private_key("ssh-ed25519")
        Path(a.private).write_bytes(key.export_private_key())
        Path(a.known_hosts).write_text(f"[{a.host}]:{a.port} " + key.export_public_key("openssh").decode().strip() +
            "\n")
    elif a.cmd == "sftp":
        import asyncssh

        from .sftp import SftpServer
        srv = SftpServer(Path(a.root), "0.0.0.0", a.port,
            asyncssh.read_private_key(a.host_key))  # nosec B104: container
        print(f"sftp on 0.0.0.0:{srv.port} root {a.root}", flush=True)
        threading.Event().wait()
    elif a.cmd == "crm":
        from .crm_api import CrmState, make_server
        st = CrmState()
        base = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=2)
        for i in range(a.accounts):
            st.upsert(f"A{i:05d}", full_name=f"Customer {i}", email=f"c{i}@example.org", marketing_consent=i % 2 == 0,
                      status="active", updated_at=(base + dt.timedelta(seconds=i)).isoformat())
        srv = make_server(st, a.port, "0.0.0.0")  # nosec B104: container
        print(f"crm api on 0.0.0.0:{a.port} with {a.accounts} accounts", flush=True)
        srv.serve_forever()
    elif a.cmd == "seed-suppliers":
        from . import suppliers
        root = Path(a.root)
        suppliers.write_file(root, "SUP001", "2026-11-08", suppliers.rows("SUP001", "2026-11-08", 250))
        suppliers.write_file(root, "SUP002", "2026-11-08", suppliers.rows("SUP002", "2026-11-08", 180))
        print("supplier files written")
    elif a.cmd == "send-webhooks":
        from . import webhooks
        secret = Path(a.secret_file).read_text().strip()
        evs = [webhooks.event(f"evt_{i:04d}", f"ORD{i % 120:04d}", "payment.succeeded", "25.00",
                              f"2026-11-07T09:{i % 60:02d}:00Z") for i in range(a.count)]
        codes = [webhooks.send(a.url, secret, e) for e in evs + evs[:1]]      # one duplicate delivery
        print("webhook responses:", {c: codes.count(c) for c in set(codes)})
        if set(codes) != {202}:
            raise SystemExit(1)
    elif a.cmd == "seed-partner":
        from . import partner
        partner.table().append(partner.day_rows(dt.date(2026, 11, 6), a.rows))
        print(f"partner table: {a.rows} rows appended")
    elif a.cmd == "send-invalid-webhooks":
        import requests

        from . import webhooks
        secret = Path(a.secret_file).read_text().strip()
        wrong_hmac_key = f"{secret}-wrong"
        ev = webhooks.event("evt_e2e_invalid_auth", "ORD_E2E_INVALID_AUTH", "payment.succeeded", "10.00",
                            "2026-11-07T10:00:00Z")
        body = __import__("json").dumps(ev).encode()
        r = requests.post(a.url, data=body, headers=webhooks.headers(wrong_hmac_key, body), timeout=10)
        if r.status_code != 401:
            print(f"FAIL: bad signature returned {r.status_code}, expected 401")
            raise SystemExit(1)
        print(f"bad signature: {r.status_code} (expected 401)")
        codes = []
        for i in range(a.count):
            ev = webhooks.event(f"evt_e2e_invalid_{i:02d}", f"ORD_E2E_INVALID_{i:02d}", "payment.unknown", "5.00",
                                f"2026-11-07T10:{i:02d}:00Z")
            codes.append(webhooks.send(a.url, secret, ev))
        print(f"invalid events: {len(codes)} sent, responses: {set(codes)}")
        if set(codes) != {202}:
            print("FAIL: not all invalid events returned 202")
            raise SystemExit(1)


if __name__ == "__main__":
    main()
