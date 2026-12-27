"""Supplier SFTP drop for pattern P1: gzip CSV with a trailer record and a control file."""
from __future__ import annotations

import csv
import gzip
import io
from pathlib import Path

HEADER = ["supplier_id", "sku", "effective_date", "cost_price", "currency", "contact_email"]


def write_file(root: Path, supplier: str, day: str, rows: list[dict], control: bool = True,
               trailer: int | None = None, name: str | None = None, header: list[str] | None = None) -> Path:
    folder = root / supplier / "out"
    folder.mkdir(parents=True, exist_ok=True)
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=header or HEADER, lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    buf.write(f"TRAILER,{len(rows) if trailer is None else trailer}\n")
    path = folder / (name or f"prices_{day.replace('-', '')}.csv.gz")
    path.write_bytes(gzip.compress(buf.getvalue().encode(), mtime=0))
    if control:
        path.with_name(path.name.split(".")[0] + ".ctl").write_text("complete\n")
    return path


def rows(supplier: str, day: str, n: int, start: int = 0, price: float = 1.0) -> list[dict]:
    return [{"supplier_id": supplier, "sku": f"SKU{i:06d}", "effective_date": day,
             "cost_price": f"{price + i / 100:.4f}", "currency": "GBP",
             "contact_email": f"accounts@{supplier.lower()}.example.org"}
            for i in range(start, start + n)]
