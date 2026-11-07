"""Wholesale partner Iceberg table for pattern P5."""
from __future__ import annotations

import datetime as dt
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError

SCHEMA = pa.schema([pa.field("partner_store_id", pa.string(), nullable=False), pa.field("sku", pa.string(), nullable=False),
                    pa.field("sales_date", pa.date32(), nullable=False), pa.field("units", pa.int64(), nullable=False),
                    pa.field("revenue", pa.decimal128(12, 2), nullable=False)])


def table(root: Path):
    root.mkdir(parents=True, exist_ok=True)
    (root / "warehouse").mkdir(exist_ok=True)
    cat = SqlCatalog("partner", uri=f"sqlite:///{root / 'catalog.db'}", warehouse=f"file://{root / 'warehouse'}")
    try:
        cat.create_namespace("retail_sales")
    except NamespaceAlreadyExistsError:
        pass
    try:
        return cat.load_table(("retail_sales", "store_sales"))
    except NoSuchTableError:
        return cat.create_table(("retail_sales", "store_sales"), schema=SCHEMA)


def day_rows(day: dt.date, n: int, units: int = 3) -> pa.Table:
    return pa.Table.from_pylist([{"partner_store_id": f"PS{i % 25:04d}", "sku": f"SKU{i:06d}", "sales_date": day,
                                  "units": units, "revenue": Decimal(f"{units * 2.5:.2f}")} for i in range(n)], schema=SCHEMA)
