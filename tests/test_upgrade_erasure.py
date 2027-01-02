import pytest
from test_common import ERASED, SPEC, TABLE, _file, source  # noqa: F401
from test_interrupted_erase import P, assert_survivors

from govingest import runner, trusted
from govingest.position import PositionStore


def test_legacy_release(plat, source):  # noqa: F811
    _file(source)
    assert runner.run(SPEC, plat)["status"] == "published"
    store = PositionStore(plat.position_dsn)
    # Disposable fixture reproduces the missing field on a pre-upgrade release.
    with store._conn() as c:
        c.execute("update govingest_release set intent=intent-'policy_facts' where pipeline_id=%s", (P,))
    assert not runner.erase(SPEC, ERASED, plat)["release_restored"]
    with pytest.raises(ValueError, match="no committed release"):
        trusted.read_committed(plat, P, TABLE)
    idle = runner.run(SPEC, plat)
    with pytest.raises(ValueError, match="no committed release"):
        trusted.read_committed(plat, P, TABLE)
    _file(source, supplier="SUP002")
    result = runner.run(SPEC, plat)
    assert result["status"] == "published", result.get("error")
    assert idle["status"] == "no_new_data"
    assert_survivors(plat)
