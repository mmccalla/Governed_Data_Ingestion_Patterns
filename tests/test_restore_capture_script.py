"""Shell contract tests: fake kubectl transport, not evidence of real CNPG recovery."""

import json
import os
import subprocess

import pytest
from conftest import REPO


@pytest.mark.parametrize(
    "case", ["clean", "busy", "missing_id", "invalid_id", "changed_commit_time", "post_marker", "unique_point"]
)
def test_named_restore_script_contract(tmp_path, case):
    fake = tmp_path / "kubectl"
    fake.write_text("""#!/usr/bin/env python3
import json, os, pathlib, re, sys
args=sys.argv[1:]; cmd=" ".join(args); case=os.environ["CASE"]; work=pathlib.Path(os.environ["OUT"])
def dump(v): print(json.dumps(v,sort_keys=True))
base={"release":["r"],"evidence_head":["h"],"position":["p"],"held_key":[],"erasure_key":[],"erasure_work":[],"cdc_head":[],"evidence_pending":[],"committed_count":1,"head_count":1}
if "get cluster." in cmd and "currentPrimary" in cmd: print("platform-pg-1")
elif "get cluster." in cmd and "-o json" in cmd: dump({"spec":{"backup":{"barmanObjectStore":{}}}})
elif "get backup." in cmd and "backupId" in cmd:
    print("" if case=="missing_id" else "invalid" if case=="invalid_id" else "20270102T103500")
elif "apply -f -" in cmd or "create -f -" in cmd:
    data=sys.stdin.read()
    if data.startswith("{"): (work/"restore-manifest.json").write_text(data)
elif "pg_stat_archiver" in cmd: print("t")
elif "pg_walfile_name" in cmd and "-c" in args: print("000000010000000000000003")
elif "psql" in args and "-i" in args:
    text=sys.stdin.read()
    if "pg_create_restore_point" not in text: sys.exit(2)
    with (work/"capture-attempts").open("a") as f:f.write("capture\\n")
    if case=="busy": print("busy")
    else:
        point=next(s.split("=",1)[1] for s in args if s.startswith("point="))
        (work/"captured-point").write_text(point)
        dump({"inventory":base,"target_lsn":"0/3000010","target_wal":"000000010000000000000003"})
elif "from restore_check" in cmd:
    print(1 if "-after" not in cmd or case=="post_marker" else 0)
elif "govingest_release" in cmd and "jsonb_build_object" in cmd:
    if case=="changed_commit_time":base["release"]=["changed_committed_at"]
    dump(base)
elif "select run_id" in cmd: print("r")
elif "govingest_release" in cmd: print("p|r|committed|1")
elif "govingest_evidence_head" in cmd: print("p|1|correct")
elif any("from govingest_"+n in cmd for n in ("position","held_key","erasure_key",
                                              "erasure_work","cdc_head","evidence_pending")): print("hash")
""")
    fake.chmod(0o700)
    sleep = tmp_path / "sleep"
    sleep.write_text("#!/bin/sh\nexit 0\n")
    sleep.chmod(0o700)
    if case == "unique_point":
        clock = tmp_path / "date"
        clock.write_text("#!/bin/sh\necho 20270102103500\n")
        clock.chmod(0o700)
    result = subprocess.run(
        ["bash", str(REPO / "deploy/demo/restore-check.sh")],
        env=dict(os.environ, PATH=f"{tmp_path}:{os.environ['PATH']}", NS="test", OUT=str(tmp_path), CASE=case),
        capture_output=True,
        text=True,
    )
    if case == "clean":
        assert result.returncode == 0, result.stderr
        manifest = json.loads((tmp_path / "restore-manifest.json").read_text())
        target = manifest["spec"]["bootstrap"]["recovery"]["recoveryTarget"]
        assert target["targetName"] == (tmp_path / "captured-point").read_text()
        assert target["backupID"] == "20270102T103500"
    elif case == "busy":
        assert result.returncode and "busy" in result.stderr
        assert len((tmp_path / "capture-attempts").read_text().splitlines()) == 5
        assert not (tmp_path / "restore-manifest.json").exists()
    elif case in {"missing_id", "invalid_id"}:
        assert result.returncode and not (tmp_path / "capture-attempts").exists()
    elif case == "changed_commit_time":
        assert result.returncode and "differ" in result.stderr
    elif case == "post_marker":
        assert result.returncode and "after the restore point" in result.stderr
    elif case == "unique_point":
        # A real unique generated identity has to go into the actual CRD.
        assert result.returncode == 0
        point = (tmp_path / "captured-point").read_text()
        assert len(point) < 64 and point.startswith("restore-check-")
        second = subprocess.run(
            ["bash", str(REPO / "deploy/demo/restore-check.sh")],
            env=dict(os.environ, PATH=f"{tmp_path}:{os.environ['PATH']}", NS="test", OUT=str(tmp_path), CASE=case),
            capture_output=True,
            text=True,
        )
        assert second.returncode == 0, second.stderr
        assert (tmp_path / "captured-point").read_text() != point


def test_kind_requires_webhook_rejection(tmp_path):
    """A webhook that accepts a target name alone must fail the kind drill."""
    fake = tmp_path / "kubectl"
    fake.write_text("#!/bin/sh\ncat >/dev/null\n")
    fake.chmod(0o700)
    manifest = {"spec": {"bootstrap": {"recovery": {"recoveryTarget": {"backupID": "id", "targetName": "p"}}}}}
    probe = REPO / "deploy/demo/restore-kind.sh"
    result = subprocess.run(
        ["bash", "-ec", 'source "$1"; check_admission "$2"', "bash", str(probe), json.dumps(manifest)],
        env=dict(os.environ, PATH=f"{tmp_path}:{os.environ['PATH']}", NS="test"),
        capture_output=True,
        text=True,
    )
    assert result.returncode and "accepted a target without backupID" in result.stderr
