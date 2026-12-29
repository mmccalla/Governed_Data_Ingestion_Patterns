"""CDC event identity and order across Kafka batches."""
import pytest


def test_late_duplicate_lsn_cannot_overwrite_a_newer_key_state():
    from govingest.cdc_order import filter_changes, token_for_key

    key = b"synthetic-only"
    token = token_for_key((1,), key)
    current = {token: {"lsn": 20, "digest": "some-newer-digest"}}
    older = {"id": 1, "status": "old", "_seq": (19, 1, 0)}
    rows, deletes, changes, stale = filter_changes([older], [], {}, ["id"], key, current)
    assert rows == [] and deletes == [] and changes == {} and stale == 1


def test_duplicate_event_and_ambiguous_same_lsn():
    from govingest.cdc_order import filter_changes

    key = b"synthetic-only"
    event = {"id": 1, "status": "new", "_seq": (22, 1, 0)}
    rows, _, heads, stale = filter_changes([event], [], {}, ["id"], key, {})
    assert rows == [event] and stale == 0
    rows, _, changes, stale = filter_changes([event], [], {}, ["id"], key, heads)
    assert not rows and not changes and stale == 1
    with pytest.raises(ValueError, match="ambiguous"):
        filter_changes([{**event, "status": "contradiction"}], [], {}, ["id"], key, heads)
