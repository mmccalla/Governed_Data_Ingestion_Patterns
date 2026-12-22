"""Kit P5 acceptance tests (Section 9.12) with the partner sales example (Section 10.6)."""
import datetime as dt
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
    snaps = [SimpleNamespace(snapshot_id=1, sequence_number=1,
                             summary=SimpleNamespace(operation=SimpleNamespace(value="append"))),
             SimpleNamespace(snapshot_id=2, sequence_number=2,
                             summary=SimpleNamespace(operation=SimpleNamespace(value="replace")))]
    fake = SimpleNamespace(metadata=SimpleNamespace(snapshots=snaps))
    monkeypatch.setattr(table_snapshot, "_source_table", lambda ctx: fake)
    out = table_snapshot.acquire(SimpleNamespace(position=1, pipeline=None))
    assert out.payloads == [] and out.new_position == 2 and not out.full_compare
