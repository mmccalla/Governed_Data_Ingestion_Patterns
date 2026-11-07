"""Kit P5 acceptance tests (Section 9.12) with the partner sales example (Section 10.6)."""
import datetime as dt
from types import SimpleNamespace

from conftest import spec, table_rows
from pyiceberg.expressions import EqualTo

from govingest import runner
from sim import partner

SPEC = spec("partner/partner-sell-out/store_sales.pipeline.yaml")
TABLE = "trusted.partner.store_sales"


def test_daily_appends_arrive_incrementally(ws, sources):
    t = partner.table(sources / "partner")
    t.append(partner.day_rows(dt.date(2026, 11, 5), 300))
    rec = runner.run(SPEC, ws)
    assert rec["status"] == "published", rec.get("error")
    t = partner.table(sources / "partner")
    t.append(partner.day_rows(dt.date(2026, 11, 6), 300))
    rec = runner.run(SPEC, ws)
    assert rec["status"] == "published" and rec["count_received"] == 300
    assert len(table_rows(ws, TABLE)) == 600


def test_partner_row_delete_starts_full_compare(ws, sources):
    t = partner.table(sources / "partner")
    t.append(partner.day_rows(dt.date(2026, 11, 5), 100))
    runner.run(SPEC, ws)
    t = partner.table(sources / "partner")
    t.delete(EqualTo("sku", "SKU000007"))
    rec = runner.run(SPEC, ws)
    assert rec["status"] == "published" and rec["rows_deleted"] == 1
    assert len(table_rows(ws, TABLE)) == 99


def test_no_new_snapshot_means_no_new_data(ws, sources):
    partner.table(sources / "partner").append(partner.day_rows(dt.date(2026, 11, 5), 10))
    runner.run(SPEC, ws)
    assert runner.run(SPEC, ws)["status"] == "no_new_data"


def test_replace_snapshot_is_ignored(monkeypatch):
    """PyIceberg cannot write a replace (compaction) snapshot, so this test gives the reader one."""
    from govingest.adapters import table_snapshot
    snaps = [SimpleNamespace(snapshot_id=1, sequence_number=1, summary=SimpleNamespace(operation=SimpleNamespace(value="append"))),
             SimpleNamespace(snapshot_id=2, sequence_number=2, summary=SimpleNamespace(operation=SimpleNamespace(value="replace")))]
    fake = SimpleNamespace(metadata=SimpleNamespace(snapshots=snaps))
    monkeypatch.setattr(table_snapshot, "_source_table", lambda ctx: fake)
    out = table_snapshot.acquire(SimpleNamespace(position=1, pipeline=None))
    assert out.payloads == [] and out.new_position == 2 and not out.full_compare
