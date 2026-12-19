"""FinOps scripts. Fake gcloud, kubectl and terraform record arguments. No test calls Google Cloud."""
from __future__ import annotations

import os
import pty
import stat
import subprocess
from pathlib import Path

from conftest import REPO

ORPHAN = REPO / "deploy/finops/orphan-check.sh"
TEARDOWN = REPO / "deploy/finops/teardown.sh"
PROJECT = "governed-data-ingest-patterns"
REGION = "us-central1"
LANDING = f"{PROJECT}-govingest-landing"
EVIDENCE = f"{PROJECT}-govingest-evidence"
CLOUDBUILD = f"{PROJECT}_cloudbuild"


def _write_exec(path: Path, body: str) -> None:
    path.write_text(body)
    path.chmod(path.stat().st_mode | stat.S_IEXEC)


def _fake_bin(tmp_path: Path, state: dict[str, str] | None = None) -> tuple[Path, Path, Path]:
    bindir = tmp_path / "bin"
    bindir.mkdir()
    log = tmp_path / "cmd.log"
    log.write_text("")
    statedir = tmp_path / "state"
    statedir.mkdir()
    defaults = {
        "cluster_answers": "0",
        "deletion_protection": "false",
        "disks": "",
        "snapshots": "",
        "clusters": "",
        "instances": "",
        "addresses": "",
        "forwarding_rules": "",
        "routers": "",
        "repositories": "",
        "secrets": "",
        "buckets": "",
        "sticky_pvc": "0",
        "landing_locked": "",
        "evidence_locked": "",
        "landing_retention": "",
        "evidence_retention": "",
    }
    defaults.update(state or {})
    for name, value in defaults.items():
        (statedir / name).write_text(value)

    fake = f"""#!/usr/bin/env python3
import os, sys
from pathlib import Path

log = Path({str(log)!r})
state = Path({str(statedir)!r})
name = Path(sys.argv[0]).name
args = sys.argv[1:]
with log.open("a") as fh:
    fh.write(name + " " + " ".join(args) + "\\n")

def read(key, default=""):
    p = state / key
    return p.read_text() if p.exists() else default

def write(key, value):
    (state / key).write_text(value)

def lines(key):
    return [ln for ln in read(key).splitlines() if ln.strip()]

def has(*parts):
    return all(p in args for p in parts)

def get_format():
    for a in args:
        if a.startswith("--format="):
            return a[9:].strip("'").strip('"')
    return None

if name == "gcloud":
    if has("compute", "disks", "list"):
        fmt = get_format()
        raw = read("disks")
        if fmt and "zone.basename()" in fmt:
            out = []
            for ln in raw.splitlines():
                if not ln.strip():
                    continue
                parts = ln.split("\\t") if "\\t" in ln else ln.split()
                if len(parts) >= 2:
                    disk_name = parts[0]
                    zone_val = parts[1]
                    if zone_val.startswith("https://"):
                        zone_val = zone_val.rsplit("/", 1)[-1]
                    out.append(f"{{disk_name}}\\t{{zone_val}}")
                else:
                    out.append(ln)
            sys.stdout.write("\\n".join(out) + ("\\n" if out else ""))
        else:
            sys.stdout.write(raw)
        sys.exit(0)
    if has("compute", "disks", "delete"):
        disk = next((a for a in args if a.startswith("pvc-") or (not a.startswith("-") and a not in ("compute", "disks", "delete"))), None)
        kept = []
        for ln in lines("disks"):
            if disk and ln.split()[0] == disk:
                continue
            kept.append(ln)
        write("disks", ("\\n".join(kept) + ("\\n" if kept else "")))
        sys.exit(0)
    if has("compute", "snapshots", "list"):
        sys.stdout.write(read("snapshots")); sys.exit(0)
    if has("container", "clusters", "list"):
        sys.stdout.write(read("clusters")); sys.exit(0)
    if has("container", "clusters", "describe"):
        if read("cluster_answers") != "1" and not lines("clusters"):
            sys.stderr.write("cluster not found\\n"); sys.exit(1)
        sys.stdout.write(read("deletion_protection") + "\\n"); sys.exit(0)
    if has("compute", "instances", "list"):
        sys.stdout.write(read("instances")); sys.exit(0)
    if has("compute", "addresses", "list"):
        sys.stdout.write(read("addresses")); sys.exit(0)
    if has("compute", "forwarding-rules", "list"):
        sys.stdout.write(read("forwarding_rules")); sys.exit(0)
    if has("compute", "routers", "list"):
        sys.stdout.write(read("routers")); sys.exit(0)
    if has("artifacts", "repositories", "list"):
        sys.stdout.write(read("repositories")); sys.exit(0)
    if has("secrets", "list"):
        sys.stdout.write(read("secrets")); sys.exit(0)
    if has("storage", "buckets", "list"):
        sys.stdout.write(read("buckets")); sys.exit(0)
    if has("storage", "buckets", "describe"):
        url = next((a for a in args if a.startswith("gs://")), "")
        bucket = url[5:]
        if bucket not in lines("buckets"):
            sys.stderr.write("not found\\n"); sys.exit(1)
        locked = ""
        retention = ""
        if bucket.endswith("-landing"):
            locked = read("landing_locked", "").strip()
            retention = read("landing_retention", "").strip()
        elif bucket.endswith("-evidence"):
            locked = read("evidence_locked", "").strip()
            retention = read("evidence_retention", "").strip()
        fmt = get_format()
        if fmt and "value(retention_policy.retentionPeriod)" in fmt:
            sys.stdout.write((retention if retention and retention != "0" else "") + "\\n")
            sys.exit(0)
        if fmt and "value(retention_policy.isLocked)" in fmt:
            if not retention or retention == "0":
                sys.stdout.write("\\n")
            elif locked == "true":
                sys.stdout.write("True\\n")
            elif locked == "false":
                sys.stdout.write("False\\n")
            else:
                sys.stdout.write((locked if locked else "") + "\\n")
            sys.exit(0)
        if fmt and "json" in fmt:
            if not retention or retention == "0":
                sys.stdout.write("{{}}\\n")
            else:
                sys.stdout.write('{{"retention_policy": {{"isLocked": %s, "retentionPeriod": "%s"}}}}\\n' % (
                    ("true" if locked == "true" else "false"), retention))
            sys.exit(0)
        sys.stdout.write("{{}}\\n")
        sys.exit(0)
    if has("storage", "buckets", "update"):
        url = next((a for a in args if a.startswith("gs://")), "")
        bucket = url[5:]
        if "--clear-retention-period" in args:
            if bucket.endswith("-landing"):
                write("landing_retention", "0")
            if bucket.endswith("-evidence"):
                write("evidence_retention", "0")
        sys.exit(0)
    if has("storage", "cp"):
        sys.exit(0)
    if has("storage", "rm") or (has("storage", "buckets", "delete")):
        url = next((a for a in args if a.startswith("gs://")), "")
        bucket = url[5:].rstrip("/")
        kept = [b for b in lines("buckets") if b != bucket]
        write("buckets", ("\\n".join(kept) + ("\\n" if kept else "")))
        sys.exit(0)
    sys.stderr.write("fake gcloud unsupported: " + " ".join(args) + "\\n")
    sys.exit(1)

if name == "kubectl":
    if read("cluster_answers") != "1":
        sys.stderr.write("cluster does not answer\\n"); sys.exit(1)
    if "delete" in args and "pvc" in args:
        if read("sticky_pvc") != "1":
            kept = [ln for ln in lines("disks") if not ln.split()[0].startswith("pvc-")]
            write("disks", ("\\n".join(kept) + ("\\n" if kept else "")))
        sys.exit(0)
    sys.stdout.write("[]\\n")
    sys.exit(0)

if name == "terraform":
    if "destroy" in args:
        for key in (
            "clusters",
            "instances",
            "snapshots",
            "addresses",
            "forwarding_rules",
            "routers",
            "repositories",
            "secrets",
        ):
            write(key, "")
        # Terraform does not manage pvc-* disks; keep them.
        kept_disks = [ln for ln in lines("disks") if ln.split()[0].startswith("pvc-")]
        write("disks", ("\\n".join(kept_disks) + ("\\n" if kept_disks else "")))
        write("cluster_answers", "0")
        kept = [b for b in lines("buckets") if b.endswith("_cloudbuild")]
        write("buckets", ("\\n".join(kept) + ("\\n" if kept else "")))
    sys.exit(0)

sys.stderr.write("unknown fake " + name + "\\n")
sys.exit(1)
"""
    for cmd in ("gcloud", "kubectl", "terraform"):
        _write_exec(bindir / cmd, fake)
    return bindir, log, statedir


def _run(script: Path, args: list[str], bindir: Path, extra_env: dict[str, str] | None = None, stdin: str | None = None):
    env = os.environ.copy()
    env["PATH"] = f"{bindir}:{env.get('PATH', '')}"
    env.setdefault("GOVINGEST_PVC_POLL_INTERVAL", "0")
    env.setdefault("GOVINGEST_PVC_POLL_MAX", "0")
    env.setdefault("GOVINGEST_SOFT_DELETE_WAIT", "0")
    if extra_env:
        env.update(extra_env)
    return subprocess.run(
        ["bash", str(script), *args],
        cwd=REPO,
        env=env,
        input=stdin,
        text=True,
        capture_output=True,
        check=False,
    )


def _run_tty(script: Path, args: list[str], bindir: Path, typed: str, extra_env: dict[str, str] | None = None):
    env = os.environ.copy()
    env["PATH"] = f"{bindir}:{env.get('PATH', '')}"
    env.setdefault("GOVINGEST_PVC_POLL_INTERVAL", "0")
    env.setdefault("GOVINGEST_PVC_POLL_MAX", "0")
    env.setdefault("GOVINGEST_SOFT_DELETE_WAIT", "0")
    if extra_env:
        env.update(extra_env)
    master, slave = pty.openpty()
    proc = subprocess.Popen(
        ["bash", str(script), *args],
        cwd=REPO,
        env=env,
        stdin=slave,
        stdout=slave,
        stderr=slave,
        text=False,
    )
    os.close(slave)
    os.write(master, (typed + "\n").encode())
    output = b""
    while True:
        try:
            chunk = os.read(master, 1024)
        except OSError:
            break
        if not chunk:
            break
        output += chunk
        if proc.poll() is not None:
            break
    proc.wait(timeout=30)
    os.close(master)
    return proc.returncode, output.decode(errors="replace")


def _tf_dir(tmp_path: Path) -> Path:
    tfdir = tmp_path / "tf"
    tfdir.mkdir()
    (tfdir / "main.tf").write_text("# test\n")
    return tfdir


def _teardown_args(tfdir: Path, evidence: Path, *extra: str) -> list[str]:
    return ["--project", PROJECT, "--region", REGION, "--tf-dir", str(tfdir), "--evidence-dir", str(evidence), *extra]


def test_finops_scripts_have_valid_syntax():
    for script in (ORPHAN, TEARDOWN):
        result = subprocess.run(["bash", "-n", str(script)], capture_output=True, text=True, check=False)
        assert result.returncode == 0, result.stderr


def test_orphan_check_fails_on_pvc_disk(tmp_path):
    bindir, _log, _state = _fake_bin(tmp_path, {"disks": "pvc-abc123\thttps://www.googleapis.com/compute/v1/projects/governed-data-ingest-patterns/zones/us-central1-a\n"})
    result = _run(ORPHAN, ["--project", PROJECT, "--region", REGION], bindir)
    assert result.returncode != 0
    assert "pvc-abc123" in result.stdout + result.stderr


def test_orphan_check_fails_on_cloudbuild_bucket(tmp_path):
    bindir, _log, _state = _fake_bin(tmp_path, {"buckets": f"{CLOUDBUILD}\n"})
    result = _run(ORPHAN, ["--project", PROJECT, "--region", REGION], bindir)
    assert result.returncode != 0
    assert CLOUDBUILD in result.stdout + result.stderr


def test_orphan_check_passes_on_clean_project(tmp_path):
    bindir, _log, _state = _fake_bin(tmp_path, {})
    result = _run(ORPHAN, ["--project", PROJECT, "--region", REGION], bindir)
    assert result.returncode == 0, result.stdout + result.stderr


def test_orphan_check_fails_on_stopped_bastion(tmp_path):
    bindir, _log, _state = _fake_bin(
        tmp_path, {"instances": "govingest-bastion us-central1-a TERMINATED\n"}
    )
    result = _run(ORPHAN, ["--project", PROJECT, "--region", REGION], bindir)
    assert result.returncode != 0
    text = result.stdout + result.stderr
    assert "govingest-bastion" in text
    assert "TERMINATED" in text


def test_orphan_check_fails_on_stopped_bastion_status_stopped(tmp_path):
    bindir, _log, _state = _fake_bin(
        tmp_path, {"instances": "govingest-bastion us-central1-a STOPPED\n"}
    )
    result = _run(ORPHAN, ["--project", PROJECT, "--region", REGION], bindir)
    assert result.returncode != 0
    text = result.stdout + result.stderr
    assert "govingest-bastion" in text
    assert "STOPPED" in text


def test_orphan_check_fails_on_zero_node_cluster(tmp_path):
    bindir, _log, _state = _fake_bin(tmp_path, {"clusters": "govingest 0 RUNNING\n"})
    result = _run(ORPHAN, ["--project", PROJECT, "--region", REGION], bindir)
    assert result.returncode != 0
    text = result.stdout + result.stderr
    assert "govingest" in text
    assert "0" in text


def test_orphan_check_is_read_only(tmp_path):
    bindir, log, _state = _fake_bin(tmp_path, {"disks": "pvc-abc123\thttps://www.googleapis.com/compute/v1/projects/governed-data-ingest-patterns/zones/us-central1-a\n"})
    _run(ORPHAN, ["--project", PROJECT, "--region", REGION], bindir)
    text = log.read_text()
    for word in ("delete", "destroy", "update", " rm"):
        assert word not in text


def test_teardown_refuses_without_confirmation(tmp_path):
    bindir, log, _state = _fake_bin(tmp_path, {"cluster_answers": "1", "disks": "pvc-abc123\thttps://www.googleapis.com/compute/v1/projects/governed-data-ingest-patterns/zones/us-central1-a\n"})
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence), bindir)
    assert result.returncode != 0
    text = log.read_text()
    assert "destroy" not in text
    assert "delete" not in text


def test_teardown_refuses_wrong_confirmation(tmp_path):
    bindir, log, _state = _fake_bin(tmp_path, {"cluster_answers": "1"})
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    code, _output = _run_tty(TEARDOWN, _teardown_args(tfdir, evidence), bindir, "wrong-project")
    assert code != 0
    assert "destroy" not in log.read_text()


def test_teardown_deletes_pvcs_and_waits_before_destroy(tmp_path):
    bindir, log, _state = _fake_bin(
        tmp_path,
        {
            "cluster_answers": "1",
            "clusters": "govingest\n",
            "disks": "pvc-abc123\thttps://www.googleapis.com/compute/v1/projects/governed-data-ingest-patterns/zones/us-central1-a\n",
            "buckets": f"{LANDING}\n{EVIDENCE}\n",
        },
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode == 0, result.stdout + result.stderr
    text = log.read_text()
    pvc_at = text.index("kubectl delete pvc --all -A --wait=false")
    destroy_at = text.index("terraform")
    assert "destroy" in text[destroy_at:]
    assert pvc_at < destroy_at
    after_pvc = text[pvc_at:destroy_at]
    assert "compute disks list" in after_pvc


def test_teardown_stops_if_pvc_disks_remain(tmp_path):
    bindir, log, _state = _fake_bin(
        tmp_path,
        {"cluster_answers": "1", "clusters": "govingest\n", "disks": "pvc-abc123\thttps://www.googleapis.com/compute/v1/projects/governed-data-ingest-patterns/zones/us-central1-a\n", "sticky_pvc": "1"},
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode != 0
    assert "destroy" not in log.read_text()


def test_teardown_deletes_orphan_pvc_disks_if_cluster_is_gone(tmp_path):
    bindir, log, state = _fake_bin(
        tmp_path,
        {"cluster_answers": "0", "disks": "pvc-abc123\thttps://www.googleapis.com/compute/v1/projects/governed-data-ingest-patterns/zones/us-central1-a\n"},
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "compute disks delete" in log.read_text()
    assert "pvc-abc123" not in (state / "disks").read_text()


def test_teardown_skips_pvc_disk_in_different_region(tmp_path):
    bindir, log, state = _fake_bin(
        tmp_path,
        {"cluster_answers": "0", "disks": "pvc-def456\thttps://www.googleapis.com/compute/v1/projects/governed-data-ingest-patterns/zones/europe-west2-a\n"},
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    text = log.read_text()
    assert "compute disks delete pvc-def456" not in text
    assert "pvc-def456" in (state / "disks").read_text()


def test_teardown_skips_pvc_disk_without_zone(tmp_path):
    bindir, log, state = _fake_bin(
        tmp_path,
        {"cluster_answers": "0", "disks": "pvc-regional\t\n"},
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    text = log.read_text()
    assert "compute disks delete pvc-regional" not in text


def test_teardown_clears_unlocked_landing_retention_before_destroy(tmp_path):
    bindir, log, _state = _fake_bin(
        tmp_path,
        {"buckets": f"{LANDING}\n", "landing_locked": "false", "landing_retention": "2592000"},
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode == 0, result.stdout + result.stderr
    text = log.read_text()
    clear_at = text.index("--clear-retention-period")
    destroy_at = text.index("destroy")
    assert clear_at < destroy_at
    assert LANDING in text[clear_at - 80 : clear_at + 80]


def test_teardown_stops_if_lock_state_is_unreadable(tmp_path):
    bindir, log, _state = _fake_bin(
        tmp_path,
        {"buckets": f"{LANDING}\n", "landing_locked": "", "landing_retention": "2592000"},
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode != 0
    assert "lock state" in result.stderr.lower() or "lock state" in result.stdout.lower()
    assert "--clear-retention-period" not in log.read_text()


def test_teardown_skips_bucket_without_retention_policy(tmp_path):
    bindir, log, _state = _fake_bin(
        tmp_path,
        {"buckets": f"{LANDING}\n", "landing_locked": "", "landing_retention": ""},
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "--clear-retention-period" not in log.read_text()


def test_teardown_keeps_evidence_without_flag(tmp_path):
    bindir, log, _state = _fake_bin(
        tmp_path,
        {"buckets": f"{EVIDENCE}\n", "evidence_locked": "false", "evidence_retention": "220752000"},
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes"), bindir)
    text = log.read_text()
    for line in text.splitlines():
        if EVIDENCE in line and "--clear-retention-period" in line:
            raise AssertionError(line)


def test_teardown_never_clears_locked_retention(tmp_path):
    bindir, log, _state = _fake_bin(
        tmp_path,
        {"buckets": f"{LANDING}\n", "landing_locked": "true", "landing_retention": "2592000"},
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode != 0
    assert "--clear-retention-period" not in log.read_text()


def test_teardown_deletes_cloudbuild_bucket(tmp_path):
    bindir, log, _state = _fake_bin(tmp_path, {"buckets": f"{CLOUDBUILD}\n"})
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode == 0, result.stdout + result.stderr
    text = log.read_text()
    destroy_at = text.index("destroy")
    cloud_at = text.index(CLOUDBUILD)
    assert destroy_at < cloud_at
    assert "--soft-delete-duration=0" in text


def test_teardown_is_idempotent_on_clean_project(tmp_path):
    bindir, log, _state = _fake_bin(tmp_path, {})
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes"), bindir)
    assert result.returncode == 0, result.stdout + result.stderr
    text = log.read_text()
    assert "compute disks delete" not in text
    assert "storage rm" not in text
    assert "buckets delete" not in text


def test_teardown_has_no_exit_trap():
    text = TEARDOWN.read_text()
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("trap "):
            raise AssertionError(stripped)
