import io
import json
import uuid

import pytest
from conftest import REPO

from govingest import compat, protect, verify
from govingest.contract import Contract
from govingest.platform import uuid7
from govingest.position import PositionConflict, PositionStore
from govingest.validate import validate

CRM = REPO / "products/crm/crm-accounts/accounts.odcs.yaml"


def test_uuid7_is_a_version_7_uuid():
    assert uuid.UUID(uuid7()).version == 7


def test_position_store_rejects_stale_write(plat):
    s = PositionStore(plat.position_dsn)
    s.compare_and_set("p", 0, "a")
    s.compare_and_set("p", 1, "b")
    with pytest.raises(PositionConflict):
        s.compare_and_set("p", 1, "c")


def test_compat_blocks_breaking_change_without_major(tmp_path):
    old = Contract.load(CRM)
    doc = dict(old.doc)
    doc["schema"] = [dict(old.doc["schema"][0],
        properties=[p for p in old.doc["schema"][0]["properties"] if p["name"] != "status"])]
    new = Contract(dict(doc, version="2.2.0"), CRM)
    assert compat.check(old,
        new) == ["breaking change without new major version (2.1.0 to 2.2.0): field removed: status"]
    assert compat.check(old, Contract(dict(doc, version="3.0.0"), CRM)) == []


def test_validate_types_and_required():
    c = Contract.load(CRM)
    good = {"account_id": "A1", "full_name": "N", "email": "a@b.co", "marketing_consent": "true", "status": "active",
            "updated_at": "2026-11-07T09:00:00Z"}
    res = validate([good, {**good, "account_id": None}, {**good, "marketing_consent": "maybe"}], c)
    assert len(res.passed) == 1
    assert [r for _, r in res.failed] == [["required:account_id"],
                                          ["type_error:marketing_consent:str is not a boolean"]]


def test_protect_actions_from_policy_and_apply():
    c = Contract.load(CRM)
    actions = protect.decide(c, "local")
    assert actions["email"] == "tokenise" and actions["full_name"] == "keep" and actions["account_id"] == "keep"
    out = protect.apply([{"email": "a@b.co", "full_name": "N"}], actions, b"k")
    assert out[0]["email"].startswith("tok_") and out[0]["full_name"] == "N"


def test_position_store_concurrent_ddl(pg_server):
    """Concurrent DDL must not raise UniqueViolation on pg_type_typname_nsp_index."""
    import multiprocessing

    import psycopg
    from conftest import new_database

    for _attempt in range(20):
        dsn = new_database(pg_server)
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("drop table if exists govingest_position cascade")
            c.execute("drop table if exists govingest_held_key cascade")

        barrier = multiprocessing.Barrier(8, timeout=30)

        def worker(dsn: str, barrier: multiprocessing.Barrier) -> None:
            barrier.wait()
            PositionStore(dsn)  # a worker exception must make its exit status nonzero

        processes = [
            multiprocessing.Process(target=worker, args=(dsn, barrier))
            for _ in range(8)
        ]
        for p in processes:
            p.start()
        try:
            for p in processes:
                p.join(timeout=30)
            assert all(p.exitcode == 0 for p in processes), (
                f"Concurrent DDL worker failure: {[p.exitcode for p in processes]}")
        finally:
            for p in processes:
                if p.is_alive():
                    p.terminate()
                    p.join(timeout=3)

        with psycopg.connect(dsn, autocommit=True) as c:
            pos = c.execute("select count(*) from govingest_position").fetchone()
            held = c.execute("select count(*) from govingest_held_key").fetchone()
            assert pos is not None and held is not None


def test_verify_opa_decisions_pass(monkeypatch):
    """Unit test for verify_opa_decisions: matching decisions pass."""
    from unittest.mock import MagicMock
    decision_id = "12345678-1234-1234-1234-123456789012"
    record = {
        "pipeline_id": "test-pipeline",
        "status": "published",
        "policy_decision_id": decision_id,
        "criterion_results": {"T1": "pass", "T2": "pass"},
    }
    plat_mock = MagicMock()
    monkeypatch.setattr(verify, "PositionStore", MagicMock())
    verify.PositionStore.return_value.authorizations.return_value = {}

    class FakeEvidence:
        def list(self, prefix):
            return ["records/test-pipeline/0000000000.json"]
        def get(self, key):
            return json.dumps({
                "sequence": 0, "prev_hash": "0" * 64, "record_hash": "abc",
                "record": record
            }).encode()

    plat_mock.evidence = FakeEvidence()
    opa_log = json.dumps({
        "decision_id": decision_id,
        "path": "ingest/publish/decision",
        "input": {"pipeline": {"pipeline_id": "test-pipeline"}},
        "result": {"allow": True, "criteria": {"T1": "pass", "T2": "pass"}}
    })
    success, errors = verify.verify_opa_decisions(io.StringIO(opa_log), plat_mock, require_server_decisions=True)
    assert success, errors


def test_verify_opa_decisions_non_uuid_fallback(monkeypatch):
    """Unit test for verify_opa_decisions: non-UUID fallback fails in strict mode."""
    from unittest.mock import MagicMock
    plat_mock = MagicMock()
    monkeypatch.setattr(verify, "PositionStore", MagicMock())
    verify.PositionStore.return_value.authorizations.return_value = {}
    record = {
        "pipeline_id": "test-pipeline",
        "status": "published",
        "policy_decision_id": "not-a-valid-uuid-string",
        "criterion_results": {"T1": "pass"},
    }

    class FakeEvidence:
        def list(self, prefix):
            return ["records/test-pipeline/0000000000.json"]
        def get(self, key):
            return json.dumps({
                "sequence": 0, "prev_hash": "0" * 64, "record_hash": "abc",
                "record": record
            }).encode()

    plat_mock.evidence = FakeEvidence()
    success, errors = verify.verify_opa_decisions(io.StringIO(""), plat_mock, require_server_decisions=True)
    assert not success
    assert any("is not a UUID" in e for e in errors)


def test_verify_opa_decisions_tampered_log(monkeypatch):
    """Unit test for verify_opa_decisions: duplicate decision_id with different results fails."""
    from unittest.mock import MagicMock
    plat_mock = MagicMock()
    monkeypatch.setattr(verify, "PositionStore", MagicMock())
    verify.PositionStore.return_value.authorizations.return_value = {}

    class FakeEvidence:
        def list(self, prefix):
            return []
        def get(self, key):
            return b"{}"

    plat_mock.evidence = FakeEvidence()
    decision_id = "12345678-1234-1234-1234-123456789012"
    log1 = json.dumps({
        "decision_id": decision_id, "path": "ingest/publish/decision",
        "result": {"allow": True, "criteria": {"T1": "pass"}}
    })
    log2 = json.dumps({
        "decision_id": decision_id, "path": "ingest/publish/decision",
        "result": {"allow": False, "criteria": {"T1": "fail"}}
    })
    success, errors = verify.verify_opa_decisions(io.StringIO(log1 + "\n" + log2), plat_mock,
        require_server_decisions=False)
    assert not success
    assert any("duplicate decision_id" in e for e in errors)


def test_verify_parse_expected():
    """Unit test for _parse_expected helper."""
    assert verify._parse_expected(None) == {}
    assert verify._parse_expected("") == {}
    assert verify._parse_expected("a=1,b=2") == {"a": 1, "b": 2}
    assert verify._parse_expected("pipeline-p1=430") == {"pipeline-p1": 430}


def test_event_receiver_lowercase_headers_and_cloudevents():
    import hashlib
    import hmac
    import time
    from unittest.mock import MagicMock

    from govingest.adapters.event_receiver import receive

    topic = MagicMock()
    body = json.dumps({"id": "e1", "source": "pay", "specversion": "1.0", "type": "payment.succeeded",
                       "data": {"order_id": "O1"}}).encode()
    ts = str(int(time.time()))
    sig = "v1=" + hmac.new(b"s", f"{ts}.".encode() + body, hashlib.sha256).hexdigest()
    status, msg = receive(topic, ["s"], 300, {"x-webhook-timestamp": ts, "x-webhook-signature": sig}, body, "order_id")
    assert status == 202 and msg == "accepted"
    topic.append.assert_called_once()


def test_event_receiver_rejects_missing_cloudevents_fields():
    import hashlib
    import hmac
    import time
    from unittest.mock import MagicMock

    from govingest.adapters.event_receiver import receive

    topic = MagicMock()
    body = json.dumps({"id": "e1", "type": "t"}).encode()
    ts = str(int(time.time()))
    sig = "v1=" + hmac.new(b"s", f"{ts}.".encode() + body, hashlib.sha256).hexdigest()
    status, msg = receive(topic, ["s"], 300, {"X-Webhook-Timestamp": ts, "X-Webhook-Signature": sig}, body)
    assert status == 400 and msg.startswith("missing_")
    topic.append.assert_not_called()


def test_event_receiver_parse_invalid_records():
    from govingest.adapters.event_receiver import parse

    payload = (
        b"not-json\n"
        b'{"__malformed__": true}\n'
        b'{"id": "e1"}\n'
        b'{"id":"e2","type":"t","time":"2026-01-01T00:00:00Z","data":{"order_id":"O"}}\n'
    )
    parsed = parse(None, "x", payload)
    assert len(parsed.records) == 1
    assert len(parsed.invalid_records) == 3


def test_receiver_http_path_and_content_length():
    import threading
    from http.client import HTTPConnection
    from unittest.mock import MagicMock

    from govingest.adapters.event_receiver import serve

    srv = serve(MagicMock(), ["s"], 300, 0, endpoint_path="/hooks/payments")
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    host, port = srv.server_address[:2]
    conn = HTTPConnection(host, port, timeout=5)
    conn.request("POST", "/wrong", body=b"{}", headers={"Content-Length": "2"})
    assert conn.getresponse().status == 404
    conn = HTTPConnection(host, port, timeout=5)
    conn.putrequest("POST", "/hooks/payments")
    conn.putheader("Content-Length", "nope")
    conn.endheaders()
    assert conn.getresponse().status == 400
    srv.shutdown()


def test_retry_after_seconds_and_http_date():
    from govingest.adapters.request import retry_after_delay

    assert retry_after_delay("2", 9) == 2.0
    assert retry_after_delay("999", 1) == 60.0
    delay = retry_after_delay("Wed, 21 Oct 2015 07:28:00 GMT", 3)
    assert delay == 0.0


def test_request_refreshed_reset_across_pages():
    from unittest.mock import MagicMock

    from govingest.adapters.request import Client

    ctx = MagicMock()
    ctx.pipeline.kit = {"max_requests_per_minute": 6000, "max_retries": 1}
    ctx.pipeline.spec = {"source": {"secret_ref": "x", "token_url": "http://t", "client_id": "c"}}
    ctx.secret.return_value = "s"
    client = Client(ctx)
    client.token = "tok"
    client.refreshed = True
    resp = MagicMock()
    resp.status_code = 200
    client.session.get = MagicMock(return_value=resp)
    client.get("http://example")
    assert client.refreshed is False


def test_compat_removed_valid_values_and_pattern():
    old = Contract.load(CRM)
    doc = json.loads(json.dumps(old.doc))
    for prop in doc["schema"][0]["properties"]:
        if prop["name"] == "status":
            prop["quality"][0]["arguments"]["validValues"] = ["active"]
        if prop["name"] == "email":
            prop["quality"][0]["arguments"]["pattern"] = "^x$"
    new = Contract(dict(doc, version="2.2.0"), CRM)
    problems = compat.breaking_changes(old, new)
    assert any("validValues removed" in p for p in problems)
    assert any("pattern changed" in p for p in problems)
    assert compat.check(old, new)


def test_cmd_compat_invalid_base_returns_1(monkeypatch):
    from govingest import cli

    def fake_run(*_a, **_k):
        return type("R", (), {"returncode": 1, "stdout": "", "stderr": ""})()

    monkeypatch.setattr(cli.subprocess, "run", fake_run)
    assert cli.main(["compat", "--base", "definitely-not-a-commit"]) == 1


def test_trusted_net_state_delete_then_create_and_create_then_delete():
    from govingest.trusted import net_state

    keys = ["id"]
    upserts = [{"id": "K1", "v": 2, "_seq": (1, 1, 2)}]
    rows, deletes, _ = net_state(upserts, [("K1",)], keys, None, delete_seqs={("K1",): (1, 1, 1)})
    assert deletes == []
    assert rows[0]["v"] == 2
    upserts = [{"id": "K1", "v": 1, "_seq": (1, 1, 1)}]
    rows, deletes, orders = net_state(upserts, [("K1",)], keys, None, {("K1",): "t"}, {("K1",): (1, 1, 2)})
    assert rows == []
    assert deletes == [("K1",)]


def test_log_capture_none_lsn_and_soft_delete_tie_break():
    from govingest.adapters import log_capture

    ctx = type("C", (), {})()
    ctx.pipeline = type("P", (), {})()
    ctx.pipeline.target = {"delete_method": "soft_delete", "order_field": "updated_at"}
    ctx.pipeline.contract = type("K", (), {"keys": ["order_id"]})()
    snap = {"payload": {"op": "r", "after": {"order_id": 1, "updated_at": "2026-01-01T00:00:00Z"},
                        "source": {"lsn": None, "txId": None, "ts_ms": 1}}}
    delete = {"payload": {"op": "d", "before": {"order_id": 1, "updated_at": "2026-01-01T00:00:00Z"},
                          "source": {"lsn": 9, "txId": 3, "ts_ms": 2000}}}
    parsed = log_capture.parse(ctx, "x", (json.dumps(snap) + "\n" + json.dumps(delete)).encode())
    assert parsed.records[0]["_seq"][0] == -1
    assert parsed.records[1]["deleted_at"] == 2000


def test_metrics_no_run_id_and_reset():
    from govingest import metrics

    metrics.reset_for_tests()
    metrics.record("p1", {"records_received": 1})
    metrics.reset_for_tests()
    assert metrics._gauges == {}


def test_key_hold_typeerror_and_ge():
    from govingest.runner import _key_hold

    class Store:
        def held_keys(self, pipeline_id):
            return set()

    p = type("P", (), {})()
    p.id = "payment-events-p3"
    p.kit = {"key_hold": True, "partition_key": "order_id"}
    p.target = {"order_field": "event_time"}
    failed = [({"order_id": "O1", "event_time": "not-a-date"}, ["bad"])]
    passed = [{"order_id": "O1", "event_time": "2026-01-01T00:00:00Z"}]
    keep, held, new_holds = _key_hold(Store(), p, passed, failed)
    assert keep == [] and len(held) == 1 and "O1" in new_holds
    failed = [({"order_id": "O1", "event_time": "2026-01-01T00:00:00Z"}, ["bad"])]
    passed = [{"order_id": "O1", "event_time": "2026-01-01T00:00:00+00:00"}]
    keep, held, _ = _key_hold(Store(), p, passed, failed)
    assert keep == [] and len(held) == 1


def test_key_hold_bypass():
    from govingest.runner import _key_hold

    class Store:
        def held_keys(self, pipeline_id):
            return {"O1"}

    p = type("P", (), {})()
    p.id = "payment-events-p3"
    p.kit = {"key_hold": True, "partition_key": "order_id"}
    p.target = {"order_field": "event_time"}
    passed = [{"order_id": "O1", "event_time": "2026-01-01T00:00:00Z"}]
    keep, held, _ = _key_hold(Store(), p, passed, [], bypass_held_key="O1")
    assert len(keep) == 1 and held == []


def test_buffer_decode_error_and_retention_gap():
    from unittest.mock import MagicMock, patch

    from govingest.buffer import BufferUnavailable, Topic

    topic = Topic({"bootstrap.servers": "x"}, "t")
    msg = MagicMock()
    msg.value.return_value = b"not-json"
    msg.key.return_value = None
    msg.partition.return_value = 0
    msg.offset.return_value = 0
    msg.error.return_value = None
    consumer = MagicMock()
    meta = MagicMock()
    meta.error = None
    meta.partitions = {0: object()}
    consumer.list_topics.return_value.topics = {"t": meta}
    consumer.get_watermark_offsets.return_value = (0, 1)
    consumer.poll.side_effect = [msg]
    with patch("govingest.buffer.Consumer", return_value=consumer):
        rows, _ = topic.read(None, timeout=1)
    assert rows[0]["value"]["__raw_decode_error__"] is True
    consumer.get_watermark_offsets.return_value = (5, 6)
    with patch("govingest.buffer.Consumer", return_value=consumer):
        try:
            topic.read({"0": 1}, timeout=1)
            raise AssertionError("expected BufferUnavailable")
        except BufferUnavailable as e:
            assert "retention gap" in str(e)


def test_topic_read_retries_not_leader_for_partition():
    from unittest.mock import MagicMock, patch

    from confluent_kafka import KafkaError, KafkaException

    from govingest.buffer import Topic

    topic = Topic({"bootstrap.servers": "x"}, "t")
    msg = MagicMock()
    msg.value.return_value = b"{}"
    msg.key.return_value = None
    msg.partition.return_value = 0
    msg.offset.return_value = 0
    msg.error.return_value = None
    consumer = MagicMock()
    meta = MagicMock()
    meta.error = None
    meta.partitions = {0: object()}
    consumer.list_topics.return_value.topics = {"t": meta}
    consumer.get_watermark_offsets.side_effect = [
        KafkaException(KafkaError(KafkaError.NOT_LEADER_FOR_PARTITION)),
        (0, 1),
    ]
    consumer.poll.side_effect = [msg]
    with patch("govingest.buffer.Consumer", return_value=consumer), patch("govingest.buffer.time.sleep"):
        rows, pos = topic.read(None, timeout=1)
    assert len(rows) == 1
    assert pos == {"0": 1}
    assert consumer.get_watermark_offsets.call_count == 2


def test_load_catalog_injects_token(tmp_path, monkeypatch):
    token = tmp_path / "token"
    token.write_text("abc")
    monkeypatch.setenv("GOVINGEST_LAKEKEEPER_TOKEN_FILE", str(token))
    monkeypatch.setenv("PYICEBERG_CATALOG__GOVINGEST__TYPE", "rest")
    monkeypatch.setenv("PYICEBERG_CATALOG__GOVINGEST__URI", "http://example")
    from govingest.platform import _catalog_token, catalog_properties

    assert _catalog_token() == "abc"
    props = catalog_properties("govingest")
    assert props["type"] == "rest"


def test_buffer_refuses_an_offset_after_the_end_of_the_topic():
    """A topic that was made again starts at offset 0. The old position must not hide its events."""
    from unittest.mock import MagicMock, patch

    import pytest

    from govingest.buffer import BufferUnavailable, Topic

    consumer = MagicMock()
    consumer.list_topics.return_value.topics = {"t": MagicMock(error=None, partitions={0: object()})}
    consumer.get_watermark_offsets.return_value = (0, 50)
    with patch("govingest.buffer.Consumer", return_value=consumer):
        with pytest.raises(BufferUnavailable, match="after the end"):
            Topic({"bootstrap.servers": "x"}, "t").read({"0": 1000}, timeout=1)


def test_receiver_refuses_a_signature_that_is_not_ascii():
    import time

    from govingest.adapters.event_receiver import verify

    assert verify("s", str(int(time.time())), b"{}", "v1=\u00e9", 300) == "bad_signature"


def test_receiver_uses_a_rotated_secret_without_a_restart():
    import threading

    from govingest.adapters.event_receiver import serve
    from sim import webhooks

    class Sink:
        def append(self, record, key=None):
            pass

    secrets = ["old"]
    srv = serve(Sink(), lambda: list(secrets), 300, 0)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        url = f"http://127.0.0.1:{srv.server_address[1]}/hooks/payments"
        event = webhooks.event("e1", "O1", "payment.succeeded", "1.00", "2026-11-07T09:00:00Z")
        assert webhooks.send(url, "new", event) == 401
        secrets[:] = ["new"]
        assert webhooks.send(url, "new", event) == 202
    finally:
        srv.shutdown()


def test_position_of_an_empty_partition_starts_at_the_oldest_offset():
    from unittest.mock import MagicMock, patch

    from govingest.buffer import Topic

    consumer = MagicMock()
    consumer.list_topics.return_value.topics = {"t": MagicMock(error=None, partitions={0: object()})}
    consumer.get_watermark_offsets.return_value = (100, 100)       # retention removed all the records
    topic = Topic({"bootstrap.servers": "x"}, "t")
    with patch("govingest.buffer.Consumer", return_value=consumer):
        assert topic.read(None) == ([], {"0": 100})
        assert topic.start_offsets == {"0": 100}
        assert topic.read({"0": 100}) == ([], {"0": 100})


@pytest.mark.parametrize(("rows", "fraction", "limit"), [
    (0, 0.1, 0), (1, 0.1, 0), (2, 0.1, 1), (10, 0.1, 9), (11, 0.1, 10), (100, 0.1, 10), (1000, 0.1, 100),
    (1000, 0.25, 250), (1000, 1.0, 999), (1000, 0, 0),
])
def test_delete_limit(rows, fraction, limit):
    from govingest.reconcile import delete_limit
    assert delete_limit(rows, fraction) == limit
