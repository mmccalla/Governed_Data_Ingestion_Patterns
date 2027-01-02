"""Independent experimental restore-capture fence, real PostgreSQL only."""

import threading
import time

import psycopg
import pytest
from test_common import SPEC, _file, source  # noqa: F401

from govingest import runner
from govingest.position import PositionStore, advisory_lock_key

KEY = 7_304_911_002
P = "supplier-prices-p1"


def lock_parts(key):
    return ((key >> 32) & 0xFFFFFFFF, key & 0xFFFFFFFF)


def waiting(c):
    hi, lo = lock_parts(KEY)
    return c.execute(
        "select exists(select 1 from pg_locks where locktype='advisory' "
        "and database=(select oid from pg_database where datname=current_database()) "
                "and classid::bigint=%s and objid::bigint=%s and not granted and mode='ShareLock')",
        (hi, lo),
    ).fetchone()[0]


def await_wait(c, done, seconds=3):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if waiting(c):
            return True
        if done.is_set():
            return False
        time.sleep(0.03)
    return False


def run_while_fenced(plat, op):
    done = threading.Event()
    errors = []

    def work():
        try:
            op()
        except BaseException as exc:
            errors.append(repr(exc))
        finally:
            done.set()

    with psycopg.connect(plat.position_dsn, autocommit=True) as observer:
        with psycopg.connect(plat.position_dsn) as fence:
            assert fence.execute("select pg_try_advisory_xact_lock(%s)", (KEY,)).fetchone()[0]
            t = threading.Thread(target=work)
            t.start()
            is_wait = await_wait(observer, done)
    t.join(5)
    assert not t.is_alive() and not errors, errors
    return is_wait


@pytest.mark.parametrize(
    "method",
    [
        "compare_and_set_with_holds",
        "prepare_release",
        "revoke_pending",
        "erasure_phase",
        "suppress_and_revoke",
        "announce_evidence",
        "outbox",
        "advance_evidence_head",
        "hold",
        "release",
        "initialise",
    ],
)
def test_each_write_transaction_fenced(plat, method):
    s = PositionStore(plat.position_dsn)
    intent = {"version": 0, "position": {"x": 1}, "holds": [], "release_key": None, "record": {}}
    entry = {"sequence": 0, "record_hash": "a" * 64, "record": {"run_id": "r", "pipeline_id": P}}
    if method == "revoke_pending":
        s.prepare_release(P, "r", intent)
    if method == "erasure_phase":
        s.suppress_and_revoke(P, "tok")
    if method == "advance_evidence_head":
        s.announce_evidence(P, entry)
    if method == "release":
        s.hold(P, {"k"})
    ops = {
        "compare_and_set_with_holds": lambda: s.compare_and_set_with_holds(P, 0, {"x": 1}, {"k"}),
        "prepare_release": lambda: s.prepare_release(P, "r", intent),
        "revoke_pending": lambda: s.revoke_pending(P, "r"),
        "erasure_phase": lambda: s.erasure_phase(P, None),
        "suppress_and_revoke": lambda: s.suppress_and_revoke(P, "tok"),
        "announce_evidence": lambda: s.announce_evidence(P, entry),
        "outbox": lambda: s.outbox(P),
        "advance_evidence_head": lambda: s.advance_evidence_head(P, None, "a" * 64),
        "hold": lambda: s.hold(P, {"k"}),
        "release": lambda: s.release(P, "k"),
        "initialise": lambda: PositionStore(plat.position_dsn),
    }
    assert run_while_fenced(plat, ops[method]), f"{method} wrote without waiting on capture fence"


def test_runner_after_session_lock_loss(plat, source, monkeypatch):  # noqa: F811
    _file(source)
    ready, go, done = threading.Event(), threading.Event(), threading.Event()
    orig = PositionStore.prepare_release
    outcomes = []

    def at_prepare(self, *args, **kw):
        ready.set()
        assert go.wait(10)
        return orig(self, *args, **kw)

    monkeypatch.setattr(PositionStore, "prepare_release", at_prepare)

    def work():
        try:
            outcomes.append(runner.run(SPEC, plat))
        except BaseException as exc:
            outcomes.append(repr(exc))
        finally:
            done.set()

    t = threading.Thread(target=work)
    t.start()
    try:
        assert ready.wait(10), outcomes
        hi, lo = lock_parts(advisory_lock_key(P))
        with psycopg.connect(plat.position_dsn, autocommit=True) as observer:
            pid = observer.execute(
                "select pid from pg_locks where locktype='advisory' "
                "and database=(select oid from pg_database where datname=current_database()) "
                "and classid::bigint=%s and objid::bigint=%s and granted and mode='ExclusiveLock'",
                (hi, lo),
            ).fetchone()[0]
            assert observer.execute("select pg_terminate_backend(%s)", (pid,)).fetchone()[0]
            with psycopg.connect(plat.position_dsn) as capture:
                assert capture.execute("select pg_try_advisory_xact_lock(%s)", (KEY,)).fetchone()[0]
                assert capture.execute("select count(*) from govingest_release").fetchone()[0] == 0
                go.set()
                blocked = await_wait(observer, done)
                num = capture.execute("select count(*) from govingest_release").fetchone()[0]
            assert blocked and num == 0, f"runner wrote across capture fence: blocked={blocked}, releases={num}"
    finally:
        go.set()
        t.join(15)
    assert not t.is_alive() and outcomes and outcomes[0]["status"] == "published", outcomes


def test_failed_mutation_does_not_leak_capture_lock(plat):
    from govingest.position import PositionConflict

    store = PositionStore(plat.position_dsn)
    with pytest.raises(PositionConflict):
        store.compare_and_set(P, 10, {"x": 1})
    with psycopg.connect(plat.position_dsn) as capture:
        assert capture.execute("select pg_try_advisory_xact_lock(%s)", (KEY,)).fetchone()[0]
        assert store.get(P) == (None, 0)


def test_capture_session_loss_releases_waiting_writer(plat):
    store = PositionStore(plat.position_dsn)
    done = threading.Event()
    errors = []

    def worker():
        try:
            store.hold(P, {"k"})
        except BaseException as exc:
            errors.append(repr(exc))
        finally:
            done.set()

    with psycopg.connect(plat.position_dsn, autocommit=True) as observer:
        capture = psycopg.connect(plat.position_dsn)
        try:
            pid = capture.execute("select pg_backend_pid()").fetchone()[0]
            assert capture.execute("select pg_try_advisory_xact_lock(%s)", (KEY,)).fetchone()[0]
            t = threading.Thread(target=worker)
            t.start()
            assert await_wait(observer, done)
            assert observer.execute("select pg_terminate_backend(%s)", (pid,)).fetchone()[0]
            t.join(5)
            assert done.is_set() and not errors, errors
        finally:
            capture.close()
        assert store.held_keys(P) == {"k"}
        with psycopg.connect(plat.position_dsn) as next_capture:
            assert next_capture.execute("select pg_try_advisory_xact_lock(%s)", (KEY,)).fetchone()[0]


def test_inventory_includes_commit_time_and_canonicalizes_timezone(plat):
    from conftest import REPO

    store = PositionStore(plat.position_dsn)
    intent = {"version": 0, "position": {"x": 1}, "holds": [], "release_key": None, "record": {}}
    store.prepare_release(P, "r", intent)
    store.compare_and_set_with_holds(P, 0, {"x": 1}, set(), release_run_id="r")
    query = (REPO / "deploy/demo/restore-inventory.sql").read_text()
    with psycopg.connect(plat.position_dsn, autocommit=True) as c:
        c.execute("set timezone = 'UTC'")
        source_inventory = c.execute(query).fetchone()[0]
        # Verify persisted-time changes are detectable; only a disposable fixture is changed.
        c.execute("update govingest_release set committed_at = NULL where pipeline_id = %s", (P,))
        changed_inventory = c.execute(query).fetchone()[0]
        assert source_inventory["release"] != changed_inventory["release"]
        assert source_inventory["committed_count"] == changed_inventory["committed_count"] == 1
        # A timezone change alone isn't a data change. Both script reads use UTC.
        c.execute("set timezone = 'America/New_York'")
        assert c.execute(query).fetchone()[0] != changed_inventory
        c.execute("set timezone = 'UTC'")
        assert c.execute(query).fetchone()[0] == changed_inventory
