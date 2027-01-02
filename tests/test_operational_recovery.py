"""No provider calls. Exercise the shell entry points with deterministic tool answers."""

import os
import subprocess

import pytest
from conftest import REPO


@pytest.mark.parametrize(
    "fault",
    ["revoked", "head", "clean", "position", "held_key", "erasure_key", "erasure_work", "cdc_head", "evidence_pending"],
)
def test_restore_compare(tmp_path, fault):
    fake = tmp_path / "kubectl"
    fake.write_text(r"""#!/usr/bin/env python3
import json, os, sys
args = sys.argv[1:]
cmd = " ".join(args)
fault = os.environ["FAULT"]
base = {"release": ["r"], "evidence_head": ["h"], "position": ["p"],
        "held_key": ["k"], "erasure_key": ["e"], "erasure_work": ["w"],
        "cdc_head": ["c"], "evidence_pending": ["n"], "committed_count": 1, "head_count": 1}
if "currentPrimary" in cmd:
    print("platform-pg-1")
elif "backupId" in cmd:
    print("20270102T103500")
elif "get cluster." in cmd and "-o json" in cmd:
    print('{"spec":{"backup":{"barmanObjectStore":{}}}}')
elif "apply -f -" in cmd or "create -f -" in cmd:
    sys.stdin.read()
elif "pg_stat_archiver" in cmd:
    print("t")
elif "pg_walfile_name" in cmd:
    print("000000010000000000000003")
elif "from restore_check" in cmd:
    print(0 if "-after" in cmd else 1)
elif "psql" in args and "-i" in args:
    assert "pg_create_restore_point" in sys.stdin.read()
    print(json.dumps({"inventory": base, "target_lsn": "0/3000010",
                      "target_wal": "000000010000000000000003"}))
elif "jsonb_build_object" in cmd and "govingest_release" in cmd:
    if fault == "revoked":
        base["release"] = ["revoked"]
    elif fault == "head":
        base["evidence_head"] = ["changed"]
    elif fault != "clean":
        base[fault] = []
    print(json.dumps(base))
""")
    fake.chmod(0o700)
    env = dict(os.environ, PATH=f"{tmp_path}:{os.environ['PATH']}", NS="test", OUT=str(tmp_path), FAULT=fault)
    result = subprocess.run(["bash", str(REPO / "deploy/demo/restore-check.sh")], env=env, capture_output=True)
    assert (result.returncode == 0) == (fault == "clean"), result.stderr
    if fault != "clean":
        assert b"restored releases, recovery state or evidence heads differ" in result.stderr


def test_erase_gate_requires_restoration():
    script = (REPO / "deploy/demo/extra-checks.sh").read_text()
    assert '"release_restored": true' in script and "released-snapshot" in script
