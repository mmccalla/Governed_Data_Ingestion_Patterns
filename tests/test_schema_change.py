"""A compatible contract change on a table that has data (D20). G5 permits a new optional field."""
import shutil

import pyarrow as pa
import pytest
import yaml
from conftest import REPO, table_rows

from govingest import compat, reconcile, runner, trusted
from govingest.contract import Contract
from sim import suppliers

PRODUCT = REPO / "products/buying/supplier-costs"
TABLE = "trusted.buying.supplier_prices"
PACK_SIZE = {"name": "pack_size", "logicalType": "integer", "physicalType": "integer", "classification": "internal"}


@pytest.fixture()
def product(plat, monkeypatch):
    folder, drop = plat.tmp / "product", plat.tmp / "drop"
    shutil.copytree(PRODUCT, folder)
    drop.mkdir()
    monkeypatch.setenv("SUPPLIER_SFTP_URL", f"file://{drop}")
    return folder, drop


def _run(plat, product, supplier, extra=None):
    folder, drop = product
    rows = [{**r, **(extra or {})} for r in suppliers.rows(supplier, "2026-11-08", 5)]
    header = [*suppliers.HEADER, *(extra or {})]
    suppliers.write_file(drop, supplier, "2026-11-08", rows, header=header)
    return runner.run(str(folder / "supplier_prices.pipeline.yaml"), plat)


def _add_field(product, field, at=None):
    path = product[0] / "supplier_prices.odcs.yaml"
    doc = yaml.safe_load(path.read_text())
    fields = doc["schema"][0]["properties"]
    fields.insert(len(fields) if at is None else at, field)
    path.write_text(yaml.safe_dump(doc, sort_keys=False))
    return path


def test_new_optional_field_becomes_a_column_and_old_rows_have_no_value(plat, product):
    assert _run(plat, product, "SUP001")["status"] == "published"
    path = _add_field(product, PACK_SIZE)
    assert compat.check(Contract.load(PRODUCT / "supplier_prices.odcs.yaml"), Contract.load(path)) == []
    rec = _run(plat, product, "SUP002", {"pack_size": "12"})
    assert rec["status"] == "published", rec.get("error")
    assert {(r["supplier_id"], r["pack_size"]) for r in table_rows(plat, TABLE)} == {("SUP001", None), ("SUP002", 12)}
    assert rec["columns_added"] == ["pack_size"]
    assert "columns_added" not in _run(plat, product, "SUP003", {"pack_size": "6"})


def test_update_of_an_old_row_can_set_the_new_column(plat, product):
    _run(plat, product, "SUP001")
    _add_field(product, PACK_SIZE)
    rec = _run(plat, product, "SUP001", {"pack_size": "3"})
    assert rec["status"] == "published", rec.get("error")
    assert {r["pack_size"] for r in table_rows(plat, TABLE)} == {3}


@pytest.mark.parametrize("at", [0, 3])
def test_new_optional_field_can_be_at_any_position_in_the_contract(plat, product, at):
    """Iceberg puts a new column last. The contract can have it in a different position."""
    _run(plat, product, "SUP001")
    path = _add_field(product, PACK_SIZE, at)
    assert compat.check(Contract.load(PRODUCT / "supplier_prices.odcs.yaml"), Contract.load(path)) == []
    rec = _run(plat, product, "SUP002", {"pack_size": "12"})
    assert rec["status"] == "published", rec.get("error")
    rows = table_rows(plat, TABLE)
    assert {(r["supplier_id"], r["pack_size"]) for r in rows} == {("SUP001", None), ("SUP002", 12)}
    assert _run(plat, product, "SUP001", {"pack_size": "3"})["status"] == "published"            # update of old rows
    assert {(r["supplier_id"], r["pack_size"]) for r in table_rows(plat, TABLE)} == {("SUP001", 3), ("SUP002", 12)}


def test_a_different_field_order_keeps_each_value_in_its_column(plat, product):
    _run(plat, product, "SUP001")
    before = sorted(table_rows(plat, TABLE), key=lambda r: r["sku"])
    path = product[0] / "supplier_prices.odcs.yaml"
    doc = yaml.safe_load(path.read_text())
    doc["schema"][0]["properties"].reverse()
    path.write_text(yaml.safe_dump(doc, sort_keys=False))
    assert compat.check(Contract.load(PRODUCT / "supplier_prices.odcs.yaml"), Contract.load(path)) == []
    rec = _run(plat, product, "SUP002")
    assert rec["status"] == "published", rec.get("error")
    rows = table_rows(plat, TABLE)
    assert sorted((r for r in rows if r["supplier_id"] == "SUP001"), key=lambda r: r["sku"]) == before
    assert len(rows) == 10


@pytest.mark.parametrize("actual", [
    pa.schema([pa.field("a", pa.string()), pa.field("b", pa.int64())]),                       # different type
    pa.schema([pa.field("a", pa.string()), pa.field("b", pa.int32(), nullable=False)]),       # different null rule
    pa.schema([pa.field("a", pa.string())]),                                                  # absent field
    pa.schema([pa.field("a", pa.string()), pa.field("c", pa.int32())]),                       # different name
    pa.schema([pa.field("a", pa.string()), pa.field("b", pa.int32()), pa.field("c", pa.int32())]),
    pa.schema([pa.field("a", pa.string()), pa.field("b", pa.int32()), pa.field("b", pa.int32())])])
def test_all_other_schema_differences_still_stop_the_release(actual):
    expected = pa.schema([pa.field("a", pa.string()), pa.field("b", pa.int32())])
    assert reconcile.schema_matches(expected, pa.schema([expected.field("b"), expected.field("a")]))
    assert not reconcile.schema_matches(expected, actual)


def test_new_required_field_on_a_table_with_data_stops_the_run(plat, product):
    _run(plat, product, "SUP001")
    _add_field(product, {**PACK_SIZE, "required": True})
    rec = _run(plat, product, "SUP002", {"pack_size": "12"})
    assert rec["status"] == "failed" and "pack_size" in rec["error"] and "major version" in rec["error"]
    assert len(table_rows(plat, TABLE)) == 5
    assert "pack_size" not in trusted.catalog(plat).load_table(trusted.ident(TABLE)).schema().column_names


def test_blocked_run_after_a_schema_change_does_not_stop_the_next_run(plat, product):
    _run(plat, product, "SUP001")
    _add_field(product, PACK_SIZE)
    with pytest.raises(runner.SimulatedCrash):
        suppliers.write_file(product[1], "SUP001", "2026-11-08",
                             [{**r, "pack_size": "3"} for r in suppliers.rows("SUP001", "2026-11-08", 5)],
                             header=[*suppliers.HEADER, "pack_size"])
        runner.run(str(product[0] / "supplier_prices.pipeline.yaml"), plat, crash_after=7)
    assert {r["pack_size"] for r in table_rows(plat, TABLE)} == {None}          # main has the old rows only
    rec = runner.run(str(product[0] / "supplier_prices.pipeline.yaml"), plat)
    assert rec["status"] == "published", rec.get("error")
    assert {r["pack_size"] for r in table_rows(plat, TABLE)} == {3}
