"""No provider calls. Exercise the shell entry points with deterministic tool answers."""

import os
import shutil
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


@pytest.mark.parametrize("fault", ["403", "missing", "copy", "mismatch", "clean"])
def test_down_validates_off_runner_copy(tmp_path, fault):
    deploy = tmp_path / "deploy"
    (deploy / "finops").mkdir(parents=True)
    (deploy / "terraform/gcp").mkdir(parents=True)
    script = deploy / "gcp-live-test.sh"
    shutil.copy(REPO / "deploy/gcp-live-test.sh", script)
    tool(deploy / "finops/teardown.sh", 'echo "$@" > called')
    tool(tmp_path / "git", "echo pinned")
    tool(tmp_path / "terraform", 'echo "$@" >> init')
    tool(tmp_path / "gcloud", """
echo "$2" >> log
case "$2" in
 ls) [ "$FAULT" != 403 ] && [ "$FAULT" != missing ] || exit 1; echo gs://test-govingest-evidence/x ;;
 rsync) [ "$FAULT" != copy ] || exit 1; echo expected > "$HANDOFF_DIR/evidence-bucket/x" ;;
 cat) if [ "$FAULT" = mismatch ]; then echo wrong; else echo expected; fi ;;
 *) exit 2 ;;
esac
""")
    handoff = tmp_path / "shared"
    handoff.mkdir()
    (handoff / "run").write_text("test europe-west2 pinned 2000000000 4102444800\n")
    (handoff / "terraform.tfvars").write_text('project = "test"')
    env = dict(os.environ, PATH=f"{tmp_path}:{os.environ['PATH']}", PROJECT="test",
               HANDOFF_DIR=str(handoff), FAULT=fault)
    result = subprocess.run(["bash", str(script), "down"], env=env, capture_output=True)
    assert "init" in (tmp_path / "init").read_text() and "ls" in (tmp_path / "log").read_text()
    assert (result.returncode == 0) == (fault == "clean"), result.stderr
    assert (tmp_path / "called").exists() == (fault == "clean")
    if fault != "clean":
        calls = (tmp_path / "init").read_text()
        assert "destroy -target=google_container_node_pool.default " in calls
        assert "bucket." not in calls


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
