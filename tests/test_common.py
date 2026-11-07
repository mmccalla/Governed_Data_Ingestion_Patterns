"""Common acceptance tests (Section 9.14). They use the P1 kit because it needs no server."""
import json

import pytest
from conftest import rows_or_none, spec, table_rows

from govingest import runner, trusted
from govingest.evidence import verify_chain
from govingest.position import PositionStore
from govingest.spec import Pipeline
from sim import suppliers

SPEC = spec("buying/supplier-costs/supplier_prices.pipeline.yaml")
TABLE = "trusted.buying.supplier_prices"


def _file(sources, n=20, supplier="SUP001"):
    suppliers.write_file(sources / "suppliers", supplier, "2026-11-08", suppliers.rows(supplier, "2026-11-08", n))


def test_crash_before_publication_changes_nothing(ws, sources):
    _file(sources)
    with pytest.raises(runner.SimulatedCrash):
        runner.run(SPEC, ws, crash_after=7)
    assert rows_or_none(ws, TABLE) == []                     # main branch has the init snapshot only
    assert PositionStore(ws).get("supplier-prices-p1") == (None, 0)
    assert runner.run(SPEC, ws)["status"] == "published"
    assert len(table_rows(ws, TABLE)) == 20


def test_crash_after_publication_rerun_adds_no_duplicates(ws, sources):
    _file(sources)
    with pytest.raises(runner.SimulatedCrash):
        runner.run(SPEC, ws, crash_after=10)
    assert len(table_rows(ws, TABLE)) == 20
    assert PositionStore(ws).get("supplier-prices-p1") == (None, 0)   # position did not move
    rec = runner.run(SPEC, ws)                                # the same file is read again
    assert rec["status"] == "published"
    assert len(table_rows(ws, TABLE)) == 20


def test_publish_conflict_when_main_moves(ws, sources):
    _file(sources)
    runner.run(SPEC, ws)
    p = Pipeline.load(SPEC)
    from decimal import Decimal
    row = dict(table_rows(ws, TABLE)[0])
    staged = trusted.stage(ws, p.contract, TABLE, "run-a", [{**row, "cost_price": Decimal("9.0000")}], [], None, {})
    other = trusted.stage(ws, p.contract, TABLE, "run-b", [{**row, "cost_price": Decimal("8.0000")}], [], None, {})
    trusted.publish(ws, other)
    with pytest.raises(trusted.PublishConflict):
        trusted.publish(ws, staged)


def test_landing_object_is_write_once(ws, sources):
    _file(sources)
    rec = runner.run(SPEC, ws)
    from pathlib import Path
    from govingest import landing
    with pytest.raises(FileExistsError):
        landing.land(ws, "suppliers", "supplier-prices-p1", rec["run_id"], "SUP001/out/prices_20261108.csv.gz", b"x", {})
    assert Path(rec["landing_uris"][0]).stat().st_mode & 0o222 == 0     # read-only after write


def test_evidence_has_eight_criteria_lineage_and_intact_chain(ws, sources):
    _file(sources)
    rec = runner.run(SPEC, ws)
    assert set(rec["criterion_results"]) == {f"T{i}" for i in range(1, 9)}
    events = [json.loads(l) for l in (ws.evidence / "openlineage.jsonl").read_text().splitlines()]
    assert [e["eventType"] for e in events] == ["START", "COMPLETE"]
    complete = events[-1]
    assert complete["run"]["runId"] == rec["run_id"]
    assert complete["run"]["facets"]["trustCriteria"]["criteria"]["T5"] == "pass"
    assert "dataQualityAssertions" in complete["inputs"][0]["inputFacets"]
    assert verify_chain(ws.evidence / "records.jsonl")


def test_tampered_evidence_breaks_the_chain(ws, sources):
    _file(sources)
    runner.run(SPEC, ws)
    _file(sources, n=5, supplier="SUP002")
    runner.run(SPEC, ws)
    chain = ws.evidence / "records.jsonl"
    lines = chain.read_text().splitlines()
    first = json.loads(lines[0])
    first["record"]["count_received"] = 999
    chain.write_text("\n".join([json.dumps(first)] + lines[1:]) + "\n")
    assert not verify_chain(chain)


def test_erasure_removes_rows_and_old_snapshots(ws, sources):
    _file(sources)
    runner.run(SPEC, ws)
    p = Pipeline.load(SPEC)
    out = trusted.erase(ws, p.contract, TABLE, [("SUP001", "SKU000003", __import__("datetime").date(2026, 11, 8))])
    rows = table_rows(ws, TABLE)
    assert len(rows) == 19 and "SKU000003" not in {r["sku"] for r in rows}
    assert out["snapshots_left"] == 1


def test_catalogue_entry_and_dcat_export(ws, sources):
    _file(sources)
    runner.run(SPEC, ws)
    entry = json.loads((ws.catalogue / "entries" / f"{TABLE}.json").read_text())
    assert entry["contract_id"] == "buying-supplier-prices" and entry["product_id"] == "supplier-costs"
    assert "contact_email" not in entry["classification"]
    dcat = json.loads((ws.catalogue / "dcat" / f"{TABLE}.jsonld").read_text())
    assert dcat["@type"] == "dcat:Dataset"
