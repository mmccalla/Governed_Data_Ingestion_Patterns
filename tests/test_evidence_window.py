"""Verifier concurrency against real pipeline locks, PostgreSQL and the configured store."""

import json
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest
from test_common import SPEC, _file, source  # noqa: F401

from govingest import cli, evidence, runner, trusted
from govingest.position import DDL_LOCK_KEY, PositionStore, advisory_lock_key

P = "supplier-prices-p1"
EV = ["verify-evidence", "--database-anchor"]
REJ = [
    "verify-reject",
    "--pipeline",
    P,
    "--expected-quarantined",
    "1",
    "--expected-failed-criterion",
    "T1",
    "--expected-event-type",
    "bad",
    "--expected-trusted-rows",
    "20",
]


def record(plat, pipeline=P):
    run = str(uuid.uuid4())
    row = {"record": {"event_type": "bad"}, "reasons": ["invalidValues:event_type"]}
    plat.quarantine.put(f"{pipeline}/{run}/bad.jsonl", json.dumps(row).encode())
    evidence.Recorder(plat).record(
        dict(
            run_id=run,
            pipeline_id=pipeline,
            status="failed",
            count_quarantined=1,
            criterion_results={"T1": "fail"},
            policy_decision_id=str(uuid.uuid4()),
        )
    )


def check(args, capsys):
    rc = cli.main(args)
    out = capsys.readouterr()
    return rc, out.out + out.err


def test_writer_between_inventory_and_files(plat, monkeypatch, capsys):
    record(plat)
    original = PositionStore.evidence_heads
    store = PositionStore(plat.position_dsn)

    def write():
        with store.pipeline_lock(P):
            record(plat)

    def heads(s):
        result = original(s)
        monkeypatch.setattr(PositionStore, "evidence_heads", original)
        with ThreadPoolExecutor(1) as pool:
            pool.submit(write).result(5)
        return result

    monkeypatch.setattr(PositionStore, "evidence_heads", heads)
    rc, out = check(EV, capsys)
    assert rc == 0 and "intact" in out, out


def test_reject_holds_target_until_result(plat, source, monkeypatch, capsys):  # noqa: F811
    _file(source)
    assert runner.run(SPEC, plat)["status"] == "published"
    record(plat)
    record(plat, "another")
    original = trusted.read_committed
    store = PositionStore(plat.position_dsn)
    started = threading.Event()
    acquired = threading.Event()

    def write():
        started.set()
        with store.pipeline_lock(P):
            acquired.set()
            record(plat)

    observations = []
    with ThreadPoolExecutor(1) as pool:

        def read(*args):
            with psycopg.connect(plat.position_dsn) as db:
                other = db.execute("select pg_try_advisory_xact_lock(%s)", (advisory_lock_key("another"),)).fetchone()
            jobs.append(pool.submit(write))
            started.wait(2)
            observations.append((other, acquired.wait(0.25)))
            return original(*args)

        jobs = []
        monkeypatch.setattr(trusted, "read_committed", read)
        rc, out = check(REJ, capsys)
        assert rc == 0, out
        jobs[0].result(5)
    assert observations == [((True,), False)] and acquired.is_set()


@pytest.mark.parametrize("args", [EV, REJ])
def test_lock_timeout_and_recovery(plat, monkeypatch, capsys, args):
    record(plat)
    monkeypatch.setattr(evidence, "CHECK_SECONDS", 0.45, raising=False)
    with PositionStore(plat.position_dsn).pipeline_lock(P):
        rc, out = check(args, capsys)
        assert rc == 1 and "busy" in out and "BROKEN" not in out, out
    monkeypatch.setattr(evidence, "CHECK_SECONDS", 60)
    assert check(EV, capsys)[0] == 0


def test_one_budget(plat, monkeypatch, capsys):
    for p in ("a", "b"):
        record(plat, p)
    monkeypatch.setattr(evidence, "CHECK_SECONDS", 1.2, raising=False)
    with psycopg.connect(plat.position_dsn) as first, psycopg.connect(plat.position_dsn) as second:
        for db, p in ((first, "a"), (second, "b")):
            db.execute("select pg_advisory_xact_lock(%s)", (advisory_lock_key(p),))
        with ThreadPoolExecutor(1) as pool:

            def release():
                time.sleep(0.75)
                first.commit()

            pool.submit(release)
            start = time.monotonic()
            rc, out = check(EV, capsys)
            elapsed = time.monotonic() - start
    assert rc == 1 and "busy" in out and 1.05 < elapsed < 1.8, (elapsed, out)


def test_ddl_timeout(plat, monkeypatch, capsys):
    record(plat)
    monkeypatch.setattr(evidence, "CHECK_SECONDS", 0.35, raising=False)
    with psycopg.connect(plat.position_dsn) as db:
        db.execute("select pg_advisory_xact_lock(%s)", (DDL_LOCK_KEY,))
        timer = threading.Timer(2, db.commit)
        timer.start()
        try:
            start = time.monotonic()
            rc, out = check(EV, capsys)
            assert rc == 1 and "busy" in out and time.monotonic() - start < 1.6, out
        finally:
            timer.cancel()
            timer.join()


@pytest.mark.parametrize("damage", ["last", "all", "change", "extra"])
@pytest.mark.parametrize("args", [EV, REJ])
def test_damage(plat, damage, args, capsys):
    record(plat)
    record(plat)
    keys = plat.evidence.list("records/")
    if damage == "last":
        plat.evidence.delete(keys[-1])
    if damage == "all":
        for key in keys:
            plat.evidence.delete(key)
    if damage == "change":
        obj = json.loads(plat.evidence.get(keys[0]))
        obj["record"]["status"] = "forged"
        plat.evidence.put(keys[0], json.dumps(obj).encode())
    if damage == "extra":
        plat.evidence.put(
            "records/other/0000000000.json", json.dumps(evidence._entry({"pipeline_id": "other"}, 0, "0" * 64)).encode()
        )
    rc, out = check(args, capsys)
    assert rc == 1 and "broken" in out.lower(), (rc, out)


def test_preflight_shares_command_deadline(plat, monkeypatch, capsys):
    plat.region = "europe-west2"
    monkeypatch.setattr(cli.Platform, "from_env", classmethod(lambda cls: plat))
    monkeypatch.setattr(evidence, "CHECK_SECONDS", 0.3, raising=False)
    monkeypatch.setattr(cli, "cmd_preflight", lambda _: threading.Event().wait(2))
    start = time.monotonic()
    rc, out = check(EV, capsys)
    assert rc == 1 and "busy" in out and time.monotonic() - start < 1.5, out
