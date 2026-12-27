"""Kit P5 acceptance tests (Section 9.12) with the partner sales example (Section 10.6)."""
import datetime as dt
import time
from types import SimpleNamespace

import pytest
from conftest import new_database, spec, table_rows
from pyiceberg.expressions import EqualTo

from govingest import runner
from sim import partner

SPEC = spec("partner/partner-sell-out/store_sales.pipeline.yaml")
TABLE = "trusted.partner.store_sales"


@pytest.fixture(autouse=True)
def partner_catalog(plat, pg_server, monkeypatch):
    """The partner shares an Iceberg catalogue. Here: a second SQL catalogue on its own Postgres database."""
    dsn = new_database(pg_server)
    monkeypatch.setenv("PYICEBERG_CATALOG__PARTNER__TYPE", "sql")
    monkeypatch.setenv("PYICEBERG_CATALOG__PARTNER__URI", dsn.replace("postgresql://", "postgresql+psycopg2://"))
    monkeypatch.setenv("PYICEBERG_CATALOG__PARTNER__WAREHOUSE", f"file://{plat.tmp / 'partner-warehouse'}")


def test_daily_appends_arrive_incrementally(plat):
    t = partner.table()
    t.append(partner.day_rows(dt.date(2026, 11, 5), 300))
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published", rec.get("error")
    t = partner.table()
    t.append(partner.day_rows(dt.date(2026, 11, 6), 300))
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published" and rec["count_received"] == 300
    assert len(table_rows(plat, TABLE)) == 600


def test_partner_row_delete_starts_full_compare(plat):
    t = partner.table()
    t.append(partner.day_rows(dt.date(2026, 11, 5), 100))
    runner.run(SPEC, plat)
    t = partner.table()
    t.delete(EqualTo("sku", "SKU000007"))
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published" and rec["rows_deleted"] == 1
    assert len(table_rows(plat, TABLE)) == 99


def test_empty_partner_table_does_not_delete_the_trusted_table(plat):
    partner.table().append(partner.day_rows(dt.date(2026, 11, 5), 100))
    runner.run(SPEC, plat)
    partner.table().delete("units >= 0")
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "failed" and rec["criterion_results"]["T5"] == "fail"
    assert len(table_rows(plat, TABLE)) == 100


def test_rows_on_a_partner_branch_do_not_publish(plat):
    partner.table().append(partner.day_rows(dt.date(2026, 11, 5), 10))
    assert runner.run(SPEC, plat)["status"] == "published"
    t = partner.table()
    t.manage_snapshots().create_branch(t.current_snapshot().snapshot_id, "wap").commit()
    partner.table().append(partner.day_rows(dt.date(2026, 11, 6), 7), branch="wap")
    assert runner.run(SPEC, plat)["status"] == "no_new_data"
    assert len(table_rows(plat, TABLE)) == 10


def test_first_run_after_snapshot_expiry_reads_the_full_table(plat):
    partner.table().append(partner.day_rows(dt.date(2026, 11, 5), 100))
    time.sleep(1.1)
    cut = dt.datetime.now(dt.timezone.utc)
    time.sleep(0.2)
    partner.table().append(partner.day_rows(dt.date(2026, 11, 6), 50))
    partner.table().maintenance.expire_snapshots().older_than(cut).commit()
    assert runner.run(SPEC, plat)["status"] == "published"
    assert len(table_rows(plat, TABLE)) == 150


def test_no_new_snapshot_means_no_new_data(plat):
    partner.table().append(partner.day_rows(dt.date(2026, 11, 5), 10))
    runner.run(SPEC, plat)
    assert runner.run(SPEC, plat)["status"] == "no_new_data"


def test_replace_snapshot_is_ignored(plat, monkeypatch):
    """Unit test of snapshot-operation filtering using a synthetic snapshot object.

    PyIceberg has no public compaction write API, so this test gives the reader a fake
    table with append and replace snapshots. It is a unit test, not an integration test.
    """
    from govingest.adapters import table_snapshot
    snaps = [SimpleNamespace(snapshot_id=1, parent_snapshot_id=None,
                             summary=SimpleNamespace(operation=SimpleNamespace(value="append"))),
             SimpleNamespace(snapshot_id=2, parent_snapshot_id=1,
                             summary=SimpleNamespace(operation=SimpleNamespace(value="replace")))]
    fake = SimpleNamespace(metadata=SimpleNamespace(snapshots=snaps), current_snapshot=lambda: snaps[-1])
    monkeypatch.setattr(table_snapshot, "_source_table", lambda ctx: fake)
    out = table_snapshot.acquire(SimpleNamespace(position=1, pipeline=None))
    assert out.payloads == [] and out.new_position == 2 and not out.full_compare
