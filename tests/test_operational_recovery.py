"""No provider calls. Exercise the shell entry points with deterministic tool answers."""

import os
import shutil
import subprocess

import pytest
from conftest import REPO


def tool(path, body):
    path.write_text("#!/bin/sh\n" + body)
    path.chmod(0o700)


@pytest.mark.parametrize("fault", ["revoked", "head", "clean"])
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


def test_down_rejects_unknown_evidence(tmp_path):
    deploy = tmp_path / "deploy"
    (deploy / "finops").mkdir(parents=True)
    script = deploy / "gcp-live-test.sh"
    shutil.copy(REPO / "deploy/gcp-live-test.sh", script)
    tool(deploy / "finops/teardown.sh", 'echo "$@" > called')
    tool(tmp_path / "gcloud", "echo 403 >&2; exit 1")
    env = dict(os.environ, PATH=f"{tmp_path}:{os.environ['PATH']}", PROJECT="test")
    result = subprocess.run(["bash", str(script), "down"], env=env, capture_output=True)
    assert result.returncode != 0 and not (tmp_path / "called").exists()


def test_erase_gate_requires_restoration():
    script = (REPO / "deploy/demo/extra-checks.sh").read_text()
    assert '"release_restored": true' in script and "released-snapshot" in script


def test_no_budget_or_cleanup_no_up(tmp_path):
    deploy = tmp_path / "deploy"
    (deploy / "finops").mkdir(parents=True)
    script = deploy / "gcp-live-test.sh"
    shutil.copy(REPO / "deploy/gcp-live-test.sh", script)
    tool(deploy / "finops/orphan-check.sh", "touch reached; exit 1")
    result = subprocess.run(
        ["bash", str(script), "up"], env={"PROJECT": "test", "PATH": os.environ["PATH"]}, capture_output=True
    )
    assert result.returncode and not (tmp_path / "reached").exists()
