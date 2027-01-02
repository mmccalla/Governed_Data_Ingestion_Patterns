"""Negative evidence integrity witnesses."""


def test_t6_anchored_inventory_rejects_tail_and_entire_chain_deletion(tmp_path):
    import hashlib
    import json

    from govingest.evidence import verify_anchored_chain
    from govingest.platform import Platform

    p = Platform(f"file://{tmp_path}/store", "postgresql://unused/db", tmp_path, region="local")
    # Independent expected head; not derived from whatever objects survived.
    prev = "0" * 64
    for i in range(2):
        rec = {"pipeline_id": "synthetic", "run_id": str(i)}
        digest = hashlib.sha256((prev + json.dumps(rec, sort_keys=True)).encode()).hexdigest()
        p.evidence.create(f"records/synthetic/{i:010d}.json", json.dumps(
            {"sequence": i, "prev_hash": prev, "record_hash": digest, "record": rec}).encode())
        prev = digest
    anchors = {"synthetic": (1, digest)}
    assert verify_anchored_chain(p, anchors) == {"synthetic": True}
    p.evidence.delete("records/synthetic/0000000001.json")
    assert verify_anchored_chain(p, anchors) == {"synthetic": False}
    p.evidence.delete("records/synthetic/0000000000.json")
    assert verify_anchored_chain(p, anchors) == {"synthetic": False}


def test_t6_start_receipt_must_match_run_and_job(tmp_path):
    import json

    from govingest.evidence import Recorder
    from govingest.platform import Platform

    p = Platform(f"file://{tmp_path}/store", "postgresql://unused/db", tmp_path, region="local")
    r = Recorder(p)
    key = r.start("01955555-5555-7555-8555-555555555555", "synthetic", "owner")
    assert r.verify_start(key, "01955555-5555-7555-8555-555555555555", "synthetic")
    event = json.loads(p.evidence.get(key))
    event["job"]["name"] = "other"
    p.evidence.delete(key)
    p.evidence.create(key, json.dumps(event).encode())
    assert not r.verify_start(key, "01955555-5555-7555-8555-555555555555", "synthetic")


def test_t6_database_anchor_detects_missing_last_or_whole_record(plat):
    from govingest.evidence import Recorder, verify_anchored_chain
    from govingest.position import PositionStore

    r = Recorder(plat)
    r.record({"pipeline_id": "synthetic", "run_id": "a"})
    r.record({"pipeline_id": "synthetic", "run_id": "b"})
    heads = PositionStore(plat.position_dsn).evidence_heads()
    assert heads["synthetic"][0] == 1
    assert verify_anchored_chain(plat, heads) == {"synthetic": True}
    plat.evidence.delete("records/synthetic/0000000001.json")
    assert verify_anchored_chain(plat, heads) == {"synthetic": False}
    plat.evidence.delete("records/synthetic/0000000000.json")
    assert verify_anchored_chain(plat, heads) == {"synthetic": False}
    import pytest
    with pytest.raises(RuntimeError, match="durable head"):
        r.record({"pipeline_id": "synthetic", "run_id": "c"})


def test_independent_signed_head_rejects_tamper_and_rollback():
    import base64
    import json

    import pytest
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

    from govingest.evidence import signed_checkpoint_heads

    key = Ed25519PrivateKey.generate()
    pub = key.public_key().public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo)
    claims = {"checkpoint_id": "audit-002", "heads": {"synthetic": {"sequence": 1, "record_hash": "a" * 64}}}
    payload = json.dumps(claims, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()
    signed = {"claims": claims, "signature": base64.b64encode(key.sign(payload)).decode()}
    assert signed_checkpoint_heads(signed, pub, "audit-002") == {"synthetic": (1, "a" * 64)}
    with pytest.raises(ValueError):
        signed_checkpoint_heads(signed, pub, "audit-003")
    claims["heads"]["synthetic"]["sequence"] = 0
    with pytest.raises(ValueError):
        signed_checkpoint_heads(signed, pub, "audit-002")


def test_cloud_verification_needs_a_signed_checkpoint_or_an_explicit_database_anchor(plat, monkeypatch, capsys):
    from govingest import cli
    from govingest.evidence import Recorder

    Recorder(plat).record({"pipeline_id": "synthetic", "run_id": "a"})
    plat.region = "europe-west2"
    monkeypatch.setattr(cli.Platform, "from_env", classmethod(lambda cls: plat))
    # Even an explicit database anchor must not bypass location admission.
    assert cli.main(["verify-evidence", "--database-anchor"]) == 1
    assert "preflight denied" in capsys.readouterr().err
    # Isolate the anchor rules from provider checks on this synthetic store.
    monkeypatch.setattr(cli.residency, "require", lambda p, platform: {"kind": "fixture"})
    assert cli.main(["verify-evidence"]) == 1
    assert cli.main(["verify-evidence", "--database-anchor"]) == 0
    assert "not independent proof" in capsys.readouterr().out
