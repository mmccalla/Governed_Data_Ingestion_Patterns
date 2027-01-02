"""No provider calls. Exercise the shell entry points with deterministic tool answers."""

import os
import subprocess

import pytest
from conftest import REPO


def tool(path, body):
    path.write_text("#!/bin/sh\n" + body)
    path.chmod(0o700)


@pytest.mark.parametrize("fault", ["revoked", "head", "clean", "position", "held_key", "erasure_key",
                                   "erasure_work", "cdc_head", "evidence_pending"])
def test_restore_compare(tmp_path, fault):
    tool(
        tmp_path / "kubectl",
        """
case "$*" in
 *currentPrimary*) echo platform-pg-1 ;;
 *"get cluster."*) echo '{"spec":{"backup":{"barmanObjectStore":{}}}}' ;;
 *"apply"*) cat >/dev/null ;;
 *pg_stat_archiver*) echo t ;;
 *pg_walfile_name*) echo wal ;;
 *"from restore_check"*) echo 1 ;;
 *"select run_id"*) echo x ;;
 *"select count(*) from govingest_evidence_head"*) echo 1 ;;
 *"from govingest_$FAULT "*)
     case "$*" in *restore-1*) echo empty ;; *) echo digest ;; esac ;;
 *"govingest_release"*)
     case "$*:$FAULT" in
       *restore-1*:revoked) echo 'p|x|revoked|1' ;;
       *) echo 'p|x|committed|1' ;;
     esac ;;
 *"govingest_evidence_head"*)
     case "$*:$FAULT" in
       *restore-1*:head) echo 'p|1|wrong' ;;
       *) echo 'p|1|correct' ;;
     esac ;;
esac
""",
    )
    env = dict(os.environ, PATH=f"{tmp_path}:{os.environ['PATH']}", NS="test", OUT=str(tmp_path), FAULT=fault)
    result = subprocess.run(["bash", str(REPO / "deploy/demo/restore-check.sh")], env=env, capture_output=True)
    assert (result.returncode == 0) == (fault == "clean"), result.stderr


def test_erase_gate_requires_restoration():
    script = (REPO / "deploy/demo/extra-checks.sh").read_text()
    assert '"release_restored": true' in script and "released-snapshot" in script
