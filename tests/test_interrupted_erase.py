import pytest
from test_common import ERASED, SPEC, TABLE, _file, source  # noqa: F401

from govingest import runner, trusted
from govingest.evidence import Recorder
from govingest.position import PositionStore

P = "supplier-prices-p1"


def unavailable(*args, **kwargs):
    raise ConnectionError("interrupted")


def assert_survivors(plat):
    rows = trusted.read_committed(plat, P, TABLE).to_pylist()
    expected = {(supplier, f"SKU{i:06d}", "2026-11-08") for supplier in ("SUP001", "SUP002")
                for i in range(20)} - {tuple(ERASED)}
    assert len(rows) == 39
    assert {(r["supplier_id"], r["sku"], str(r["effective_date"])) for r in rows} == expected


def test_interrupted_abandon(plat, source, monkeypatch):  # noqa: F811
    _file(source)
    assert runner.run(SPEC, plat)["status"] == "published"
    _file(source, supplier="SUP002")
    store = PositionStore(plat.position_dsn)
    with monkeypatch.context() as m:
        m.setattr(Recorder, "complete", unavailable)
        assert runner.run(SPEC, plat)["status"] == "published_post_step_error"
        assert store.pending_release(P)
        m.setattr(runner, "_abandon", unavailable)
        assert not runner.erase(SPEC, ERASED, plat)["release_restored"]
    with pytest.raises(ValueError, match="no committed release"):
        trusted.read_committed(plat, P, TABLE)
    for _ in range(3):
        assert not runner.erase(SPEC, ERASED, plat)["release_restored"]
        assert store.pending_release(P) is None
        with pytest.raises(ValueError, match="no committed release"):
            trusted.read_committed(plat, P, TABLE)
    result = runner.run(SPEC, plat)
    assert result["status"] == "published", result.get("error")
    assert_survivors(plat)
