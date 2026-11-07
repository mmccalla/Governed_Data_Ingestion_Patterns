import os
from pathlib import Path

import pytest

from govingest import secrets
from govingest.workspace import Workspace

REPO = Path(__file__).resolve().parents[1]


@pytest.fixture()
def ws(tmp_path, monkeypatch):
    monkeypatch.setenv("GOVINGEST_HOME", str(tmp_path / "ws"))
    monkeypatch.setenv("GOVINGEST_SOURCES", str(tmp_path / "sources"))
    w = Workspace.from_env()
    secrets.put("prod/platform/tokenisation-key", "test-tokenisation-key", w)
    return w


@pytest.fixture()
def sources(tmp_path):
    p = tmp_path / "sources"
    p.mkdir(exist_ok=True)
    return p


def spec(rel: str) -> str:
    return str(REPO / "products" / rel)


def table_rows(ws, table: str) -> list[dict]:
    from govingest import trusted
    return trusted.catalog(ws).load_table(trusted.ident(table)).scan().to_arrow().to_pylist()


def rows_or_none(ws, table: str):
    from pyiceberg.exceptions import NoSuchTableError
    try:
        return table_rows(ws, table)
    except NoSuchTableError:
        return None
