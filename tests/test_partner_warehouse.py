"""Exercise P5 admission and the partner REST warehouse selector."""

import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlsplit

import pytest
from conftest import spec
from test_locations import cloud  # noqa: F401

from govingest import residency
from govingest.platform import load_iceberg_catalog
from govingest.spec import Pipeline


def partner(cloud, m, w):  # noqa: F811
    _, plat, write = cloud
    write()
    m.setenv("PYICEBERG_CATALOG__PARTNER__URI", "https://partner.example.org/catalog")
    m.setenv("PYICEBERG_CATALOG__PARTNER__WAREHOUSE", w)
    return Pipeline.load(spec("partner/partner-sell-out/store_sales.pipeline.yaml")), plat


def test_partner(cloud, monkeypatch):  # noqa: F811
    assert residency.require(*partner(cloud, monkeypatch, "acme-sales"))["kind"] == "deployment-record"


@pytest.mark.parametrize("bad", ["", "   ", "${X}"])
def test_bad_warehouse(cloud, monkeypatch, bad):  # noqa: F811
    p, plat = partner(cloud, monkeypatch, bad)
    with pytest.raises(residency.ResidencyDenied):
        residency.require(p, plat)


def test_wrong_platform(cloud, monkeypatch):  # noqa: F811
    p, plat, write = cloud
    write()
    assert residency.require(p, plat)
    monkeypatch.setenv("PYICEBERG_CATALOG__GOVINGEST__WAREHOUSE", "other")
    with pytest.raises(residency.ResidencyDenied):
        residency.require(p, plat)


def test_wire(cloud, monkeypatch):  # noqa: F811
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(
                b'{"defaults":{},"overrides":{"prefix":"synthetic-acme"}}'
                if "config" in self.path
                else b'{"namespaces":[["retail_sales"]]}'
            )

    with HTTPServer(("127.0.0.1", 0), Handler) as srv:
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            p, plat = partner(cloud, monkeypatch, "acme-sales")
            monkeypatch.setenv("PYICEBERG_CATALOG__PARTNER__TYPE", "rest")
            monkeypatch.setenv("PYICEBERG_CATALOG__PARTNER__URI", f"http://127.0.0.1:{srv.server_port}")
            monkeypatch.setenv("GOVINGEST_LAKEKEEPER_TOKEN_FILE", "/nonexistent")
            residency.require(p, plat)
            assert load_iceberg_catalog("partner").list_namespaces() == [("retail_sales",)]
            assert parse_qs(urlsplit(requests[0]).query)["warehouse"] == ["acme-sales"]
            assert "/synthetic-acme/namespaces" in requests[1]
        finally:
            srv.shutdown()
            t.join()
