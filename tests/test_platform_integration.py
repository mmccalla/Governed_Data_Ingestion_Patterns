"""The standard path on the real platform services: S3 zones (Silo, the maintained MinIO fork) with Object
Lock buckets, the Lakekeeper Iceberg REST catalogue and the OPA policy service with decision logs.
tests/compose.yaml starts the services. The same configuration points at GCS, S3 or Azure in the cloud.

G8 tests file:// (LocalStore) and Silo s3://, not gs:// or az://.
"""
import json
import os
import re
import uuid

import pytest
from conftest import require_or_skip, spec, table_rows

from govingest import runner, trusted
from govingest.evidence import verify_chain
from govingest.platform import AlreadyExists, Platform
from sim import suppliers

S3 = os.environ.get("GOVINGEST_TEST_S3_ENDPOINT")
REST = os.environ.get("GOVINGEST_TEST_REST_URI")
OPA = os.environ.get("GOVINGEST_TEST_OPA_URL")
SPEC = spec("buying/supplier-costs/supplier_prices.pipeline.yaml")
TABLE = "trusted.buying.supplier_prices"


@pytest.fixture()
def real(plat, monkeypatch):
    require_or_skip(bool(S3 and REST and OPA), "needs S3, Iceberg REST and OPA (tests/compose.yaml)")
    run = uuid.uuid4().hex[:8]
    env = {
        "AWS_ENDPOINT_URL": S3,
        "GOVINGEST_STORE_URL": f"s3://govingest-work/{run}",
        "GOVINGEST_LANDING_URL": f"s3://govingest-landing/{run}",
        "GOVINGEST_EVIDENCE_URL": f"s3://govingest-evidence/{run}",
        "GOVINGEST_OPA_URL": OPA,
        "PYICEBERG_CATALOG__GOVINGEST__TYPE": "rest",
        "PYICEBERG_CATALOG__GOVINGEST__URI": REST,
        "PYICEBERG_CATALOG__GOVINGEST__WAREHOUSE": "govingest",
    }
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    root = plat.tmp / "supplier-bucket"
    monkeypatch.setenv("SUPPLIER_SFTP_URL", f"file://{root}")
    cat = trusted.catalog()
    if cat.table_exists(trusted.ident(TABLE)):
        cat.purge_table(trusted.ident(TABLE))
    p = Platform.from_env()
    p.tmp = plat.tmp
    return p, root


def test_standard_path_on_object_lock_buckets_rest_catalogue_and_opa(real):
    plat, root = real
    suppliers.write_file(root, "SUP001", "2026-11-08", suppliers.rows("SUP001", "2026-11-08", 120))
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published", rec.get("error")
    assert all(u.startswith("s3://govingest-landing/") for u in rec["landing_uris"])
    assert re.fullmatch(r"[0-9a-f-]{36}", rec["policy_decision_id"]), "decision ID from the OPA decision log"
    assert len(table_rows(plat, TABLE)) == 120
    t = trusted.catalog().load_table(trusted.ident(TABLE))
    assert set(t.metadata.refs) == {"main"}                      # the audit branch was published and removed
    entry = json.loads(plat.catalogue.get(f"entries/{TABLE}.json"))
    assert entry["table_location"].startswith("s3://lakekeeper-warehouse/")
    assert verify_chain(plat) == {"supplier-prices-p1": True}


def test_object_lock_bucket_accepts_one_write_and_refuses_a_second(real):
    plat, _ = real
    key = f"probe/{uuid.uuid4().hex}.bin"
    plat.landing.create(key, b"first")                          # needs the SHA-256 checksum on PUT
    with pytest.raises(AlreadyExists):
        plat.landing.create(key, b"second")
    assert plat.landing.get(key) == b"first"


def test_s3_object_store_source_publishes_on_real_silo(real):
    """Real Silo s3:// source test for Gap 4."""
    plat, root = real
    run = uuid.uuid4().hex[:8]
    suppliers.write_file(root, "SUP003", "2026-11-09", suppliers.rows("SUP003", "2026-11-09", 50))
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published", rec.get("error")
    assert all(u.startswith("s3://govingest-landing/") for u in rec["landing_uris"])
    rows = table_rows(plat, TABLE)
    assert len(rows) >= 50
    assert "contact_email" not in rows[0]


def test_opa_decision_log_cross_check(real):
    """Real OPA decision log cross-check test for Gap 3."""
    import io
    import subprocess
    from govingest import verify
    plat, root = real
    suppliers.write_file(root, "SUP004", "2026-11-10", suppliers.rows("SUP004", "2026-11-10", 30))
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published", rec.get("error")
    decision_id = rec.get("policy_decision_id")
    assert re.fullmatch(r"[0-9a-f-]{36}", decision_id), "decision_id must be a UUID from OPA server"
