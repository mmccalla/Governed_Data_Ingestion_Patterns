"""Kit P1 acceptance tests (Section 9.8) with the supplier price files example (Section 10.5).

The source is a real SFTP server. The host key is checked.
G8 tests file:// (LocalStore) and SFTP. See test_platform_integration.py for Silo s3://.
"""
import gzip
import shutil

import pytest
from conftest import put_secret, rows_or_none, spec, table_rows

from govingest import runner
from sim import suppliers
from sim.sftp import PASSWORD, SftpServer

SPEC = spec("buying/supplier-costs/supplier_prices.pipeline.yaml")
TABLE = "trusted.buying.supplier_prices"


@pytest.fixture()
def drop(plat, monkeypatch):
    root = plat.tmp / "sftp-root"
    root.mkdir()
    srv = SftpServer(root)
    monkeypatch.setenv("SUPPLIER_SFTP_URL", srv.url)
    put_secret(plat, "prod/suppliers/sftp", PASSWORD)
    put_secret(plat, "prod/suppliers/sftp-host-key", srv.known_hosts)
    yield root
    srv.close()


def test_nightly_files_publish_and_contact_email_is_removed(plat, drop):
    suppliers.write_file(drop, "SUP001", "2026-11-08", suppliers.rows("SUP001", "2026-11-08", 250))
    suppliers.write_file(drop, "SUP002", "2026-11-08", suppliers.rows("SUP002", "2026-11-08", 180))
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published", rec.get("error")
    assert rec["count_received"] == 430 and rec["reconciliation"]["success"]
    rows = table_rows(plat, TABLE)
    assert len(rows) == 430 and "contact_email" not in rows[0]


def test_unknown_host_key_stops_the_run(plat, drop):
    suppliers.write_file(drop, "SUP001", "2026-11-08", suppliers.rows("SUP001", "2026-11-08", 5))
    other = SftpServer(drop)                          # same files, different host key
    put_secret(plat, "prod/suppliers/sftp-host-key", other.known_hosts.replace(str(other.port), "1"))
    rec = runner.run(SPEC, plat)
    other.close()
    assert rec["status"] == "failed" and "SSHException" in rec["error"]


def test_file_without_control_file_is_not_copied(plat, drop):
    suppliers.write_file(drop, "SUP003", "2026-11-08", suppliers.rows("SUP003", "2026-11-08", 10), control=False)
    assert runner.run(SPEC, plat)["status"] == "no_new_data"


def test_same_file_again_and_same_content_new_name_are_skipped(plat, drop):
    p = suppliers.write_file(drop, "SUP001", "2026-11-08", suppliers.rows("SUP001", "2026-11-08", 50))
    assert runner.run(SPEC, plat)["status"] == "published"
    assert runner.run(SPEC, plat)["status"] == "no_new_data"
    shutil.copy(p, p.with_name("prices_20261108_resend.csv.gz"))
    p.with_name("prices_20261108_resend.ctl").write_text("complete\n")
    assert runner.run(SPEC, plat)["status"] == "no_new_data"
    assert len(table_rows(plat, TABLE)) == 50


def test_damaged_file_fails_reconciliation_and_nothing_publishes(plat, drop):
    suppliers.write_file(drop, "SUP001", "2026-11-08", suppliers.rows("SUP001", "2026-11-08", 100), trailer=200)
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "failed" and "T5 failed" in rec["error"]
    assert table_rows(plat, TABLE) == []


def _bad_file(drop, kind):
    good = suppliers.rows("SUP002", "2026-11-08", 100)
    if kind == "wrong total":
        return suppliers.write_file(drop, "SUP002", "2026-11-08", good, trailer=200)
    if kind == "invalid rows":
        return suppliers.write_file(drop, "SUP002", "2026-11-08", [{**r, "cost_price": "-1"} for r in good])
    path = suppliers.write_file(drop, "SUP002", "2026-11-08", good)
    text = gzip.decompress(path.read_bytes())
    path.write_bytes({"not gzip": b"not a gzip file", "not utf-8": gzip.compress(b"\xff\xfe" + text),
                      "cut before the trailer": gzip.compress(text.splitlines(keepends=True)[0]),
                      "unknown column": gzip.compress(text.replace(b"contact_email", b"contact_mail", 1))}[kind])
    return path


@pytest.mark.parametrize("kind", ["wrong total", "invalid rows", "not gzip", "not utf-8", "cut before the trailer",
                                  "unknown column"])
def test_one_bad_file_goes_to_quarantine_and_the_others_publish(plat, drop, kind):
    suppliers.write_file(drop, "SUP001", "2026-11-08", suppliers.rows("SUP001", "2026-11-08", 100))
    _bad_file(drop, kind)
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published", rec.get("error")
    assert {r["supplier_id"] for r in table_rows(plat, TABLE)} == {"SUP001"}
    assert [("SUP002" in p["name"], bool(p["reason"])) for p in rec["payloads_quarantined"]] == [(True, True)]
    assert any("payload" in k for k in plat.quarantine.list("supplier-prices-p1/"))
    assert runner.run(SPEC, plat)["status"] == "no_new_data"             # the same bad file is not read again
    suppliers.write_file(drop, "SUP002", "2026-11-08", suppliers.rows("SUP002", "2026-11-08", 90))
    assert runner.run(SPEC, plat)["status"] == "published"                # the corrected file is
    assert len(table_rows(plat, TABLE)) == 190


@pytest.mark.parametrize("kind", ["wrong total", "not gzip", "unknown column"])
def test_run_fails_when_no_file_is_good(plat, drop, kind):
    _bad_file(drop, kind)
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "failed" and not rows_or_none(plat, TABLE)


def test_negative_price_fails_t1(plat, drop):
    r = suppliers.rows("SUP001", "2026-11-08", 5)
    r[2]["cost_price"] = "-1.0000"
    suppliers.write_file(drop, "SUP001", "2026-11-08", r)
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "failed" and rec["criterion_results"]["T1"] == "fail"


def test_object_store_source_works_the_same(plat, monkeypatch):
    root = plat.tmp / "bucket"
    suppliers.write_file(root, "SUP001", "2026-11-08", suppliers.rows("SUP001", "2026-11-08", 30))
    monkeypatch.setenv("SUPPLIER_SFTP_URL", f"file://{root}")       # s3://, gs:// or az:// in the same way
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published", rec.get("error")
    assert len(table_rows(plat, TABLE)) == 30
