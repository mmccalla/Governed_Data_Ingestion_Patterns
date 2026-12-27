"""Kit P2 acceptance tests (Section 9.9) with the CRM accounts example (Section 10.3)."""
import datetime as dt

import pytest
from conftest import put_secret, spec, table_rows

from govingest import runner
from sim.crm_api import CLIENT_SECRET, CrmState, start

SPEC = spec("crm/crm-accounts/accounts.pipeline.yaml")
TABLE = "trusted.crm.accounts"


@pytest.fixture()
def crm(plat, monkeypatch):
    put_secret(plat, "prod/crm/api-client", CLIENT_SECRET)
    st = CrmState()
    base = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=2)
    for i in range(1203):
        st.upsert(f"A{i:05d}", full_name=f"Customer {i}", email=f"c{i}@example.org", marketing_consent=i % 2 == 0,
                  status="active", updated_at=(base + dt.timedelta(seconds=i)).isoformat())
    srv, url = start(st)
    monkeypatch.setenv("CRM_BASE_URL", url)
    yield st
    srv.shutdown()


def _recent(minutes=6):
    return (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=minutes)).isoformat()


def test_first_run_pages_and_tokenises_email(plat, crm):
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published", rec.get("error")
    assert len(rec["landing_uris"]) == 3                         # 1203 rows, 500 for each page
    rows = {r["account_id"]: r for r in table_rows(plat, TABLE)}
    assert rows["A00001"]["email"].startswith("tok_") and rows["A00001"]["full_name"] == "Customer 1"


def test_overlap_gives_no_duplicates_and_change_arrives(plat, crm):
    runner.run(SPEC, plat)
    crm.upsert("A00007", marketing_consent=True, updated_at=_recent())
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published"
    rows = table_rows(plat, TABLE)
    assert len(rows) == 1203 and len({r["account_id"] for r in rows}) == 1203
    assert next(r for r in rows if r["account_id"] == "A00007")["marketing_consent"] is True


def test_hard_delete_found_by_key_comparison(plat, crm):
    runner.run(SPEC, plat)
    crm.delete("A00002")
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published", rec.get("error")
    assert rec["rows_deleted"] == 1
    assert "A00002" not in {r["account_id"] for r in table_rows(plat, TABLE)}


def test_rate_limit_429_is_retried(plat, crm):
    crm.faults["429_once"] = True
    assert runner.run(SPEC, plat)["status"] == "published"


def test_expired_token_refreshes_once(plat, crm):
    crm.faults["expire_tokens_once"] = True
    assert runner.run(SPEC, plat)["status"] == "published"


def test_refused_client_stops_run_and_watermark_does_not_move(plat, crm):
    runner.run(SPEC, plat)
    from govingest.position import PositionStore
    before = PositionStore(plat.position_dsn).get("crm-accounts-p2")
    crm.faults["refuse_tokens"] = True
    crm.tokens.clear()
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "failed" and "TokenRefused" in rec["error"]
    assert PositionStore(plat.position_dsn).get("crm-accounts-p2") == before


def test_bad_email_is_quarantined_others_publish(plat, crm):
    crm.upsert("A99999", full_name="X", email="not-an-email", marketing_consent=False,
               status="active", updated_at=_recent(30))
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "published" and rec["quarantine_reasons"] == {"invalidValues": 1}
    q = [k for k in plat.quarantine.list("crm-accounts-p2/") if k.endswith("invalidValues.jsonl")]
    assert q and "not-an-email" in plat.quarantine.get(q[0]).decode()


def test_empty_key_list_does_not_delete_the_table(plat, crm):
    """A source fault can give an empty key list. The delete limit must stop the run before publication."""
    runner.run(SPEC, plat)
    crm.accounts.clear()
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "failed" and rec["criterion_results"]["T5"] == "fail"
    assert len(table_rows(plat, TABLE)) == 1203


def test_response_without_total_fails_t5(plat, crm, monkeypatch):
    from govingest.adapters import request
    original = request.Client.get

    def get_without_total(self, url, params=None, attempt=0):
        r = original(self, url, params, attempt)
        body = r.json()
        body.pop("total", None)
        r.json = lambda: body
        return r

    monkeypatch.setattr(request.Client, "get", get_without_total)
    rec = runner.run(SPEC, plat)
    assert rec["status"] == "failed" and rec["criterion_results"]["T5"] == "fail"
    assert table_rows(plat, TABLE) == []


def _keep(crm, count):
    for key in sorted(crm.accounts)[count:]:
        crm.accounts.pop(key)


@pytest.mark.parametrize(("rows", "left", "status"), [
    (9, 8, "published"), (9, 1, "published"), (9, 0, "failed"), (1, 0, "failed"),
    (50, 40, "published"), (50, 39, "failed"),
])
def test_delete_limit_of_a_small_table(plat, crm, rows, left, status):
    """10 deletes are always permitted, but never all the rows of a table (D23)."""
    _keep(crm, rows)
    assert runner.run(SPEC, plat)["status"] == "published"
    _keep(crm, left)
    rec = runner.run(SPEC, plat)
    assert rec["status"] == status, rec
    assert len(table_rows(plat, TABLE)) == (left if status == "published" else rows)
