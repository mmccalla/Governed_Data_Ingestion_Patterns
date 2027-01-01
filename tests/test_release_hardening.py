"""Release ledger contract: an Iceberg commit alone is not a governed release."""
import pytest

from govingest.position import PositionConflict, PositionStore


def test_release_pointer_and_checkpoint_commit_atomically(plat):
    store = PositionStore(plat.position_dsn)
    store.prepare_release("p", "r", {"snapshot": 42, "base": 1, "version": 0,
                                      "position": {"offset": 4}, "holds": ["held"], "release_key": None})
    assert store.pending_release("p")["snapshot"] == 42
    assert store.committed_release("p") is None
    with pytest.raises(PositionConflict):
        store.compare_and_set_with_holds("p", 99, {"offset": 4}, {"held"}, release_run_id="r")
    assert store.pending_release("p")["snapshot"] == 42
    assert store.committed_release("p") is None
    assert store.get("p") == (None, 0) and not store.held_keys("p")
    with pytest.raises(PositionConflict):
        store.compare_and_set_with_holds("p", 0, {"offset": 5}, {"held"}, release_run_id="r")
    assert store.get("p") == (None, 0) and store.committed_release("p") is None
    store.compare_and_set_with_holds("p", 0, {"offset": 4}, {"held"}, release_run_id="r")
    assert store.committed_release("p")["snapshot"] == 42
    assert store.pending_release("p") is None
    assert store.get("p") == ({"offset": 4}, 1) and store.held_keys("p") == {"held"}
