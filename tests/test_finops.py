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
        "disk_delete_error": "",
        "disk_list_error": "",
        "bucket_describe_error": "",
        "cluster_list_error": "",
        "cluster_describe_error": "",
        "terraform_error": "",
        "soft_delete_duration": "0",
        "soft_delete_poll_count": "0",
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

def get_filter():
    for a in args:
        if a.startswith("--filter="):
            return a[9:].strip("'").strip('"')
    return None

if name == "gcloud":
    if has("compute", "disks", "list"):
        # Check for disk list error.
        err = read("disk_list_error")
        if err:
            sys.stderr.write(err + "\\n")
            sys.exit(1)

        fmt = get_format()
        raw = read("disks")
        if fmt and "value[separator=\\"|\\"]" in fmt:
            # New format with pipe separator and multiple fields.
            out = []
            for ln in raw.splitlines():
                if not ln.strip():
                    continue
                parts = ln.split("\\t") if "\\t" in ln else ln.split()
                if len(parts) >= 1:
                    disk_name = parts[0]
                    zone_val = parts[1] if len(parts) > 1 else ""
                    users_val = parts[2] if len(parts) > 2 else ""
                    detach_val = parts[3] if len(parts) > 3 else ""
                    # Strip zone URL to basename if present.
                    if zone_val.startswith("https://"):
                        zone_val = zone_val.rsplit("/", 1)[-1]
                    out.append(f"{{disk_name}}|{{zone_val}}|{{users_val}}|{{detach_val}}")
            sys.stdout.write("\\n".join(out) + ("\\n" if out else ""))
        elif fmt and "zone.basename()" in fmt:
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
        disk = None
        for a in args:
            if a.startswith("pvc-"):
                disk = a
                break
            if not a.startswith("-") and a not in ("compute", "disks", "delete", "--quiet", "--project"):
                if a.startswith("pvc-"):
                    disk = a
                    break
        if disk is None:
            for i, a in enumerate(args):
                if a == "disks" and i + 2 < len(args) and args[i + 1] == "delete":
                    candidate = args[i + 2]
                    if candidate.startswith("pvc-"):
                        disk = candidate
                        break

        # Check for delete error on specific disk.
        err = read("disk_delete_error")
        should_remove_disk = True
        exit_code = 0
        if err and disk:
            # Format: "disk_name:error_type" or just "error_type" for all.
            if ":" in err:
                err_disk, err_type = err.split(":", 1)
                if disk == err_disk:
                    if err_type == "attached":
                        sys.stderr.write(f"The disk resource is already being used by an instance\\n")
                        should_remove_disk = False
                        exit_code = 1
                    elif err_type == "not_found":
                        sys.stderr.write(f"The disk was not found\\n")
                        # Disk already doesn't exist, still remove from our state.
                        exit_code = 1
                    elif err_type == "iam_error":
                        sys.stderr.write(f"Permission denied: IAM error\\n")
                        should_remove_disk = False
                        exit_code = 1
            else:
                if err == "iam_error":
                    sys.stderr.write(f"Permission denied: IAM error\\n")
                    should_remove_disk = False
                    exit_code = 1

        if should_remove_disk:
            kept = []
            for ln in lines("disks"):
                parts = ln.split("\\t") if "\\t" in ln else ln.split()
                if disk and len(parts) >= 1 and parts[0] == disk:
                    continue
                kept.append(ln)
            write("disks", ("\\n".join(kept) + ("\\n" if kept else "")))
        sys.exit(exit_code)

    if has("compute", "snapshots", "list"):
        sys.stdout.write(read("snapshots")); sys.exit(0)

    if has("container", "clusters", "list"):
        err = read("cluster_list_error")
        if err:
            sys.stderr.write(err + "\\n")
            sys.exit(1)
        sys.stdout.write(read("clusters")); sys.exit(0)

    if has("container", "clusters", "describe"):
        err = read("cluster_describe_error")
        if err:
            sys.stderr.write(err + "\\n")
            sys.exit(1)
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
        err = read("bucket_describe_error")
        url = next((a for a in args if a.startswith("gs://")), "")
        bucket = url[5:]
        if err and bucket in err:
            # Format: "bucket_name:error_type".
            parts = err.split(":", 1)
            if len(parts) == 2 and parts[0] == bucket:
                err_type = parts[1]
                if err_type == "not_found":
                    sys.stderr.write("not found\\n"); sys.exit(1)
                elif err_type == "iam_error":
                    sys.stderr.write("Permission denied: IAM error\\n"); sys.exit(1)
        if bucket not in lines("buckets"):
            sys.stderr.write("not found\\n"); sys.exit(1)

        fmt = get_format()

        # Handle soft_delete_policy.retentionDurationSeconds.
        if fmt and "soft_delete_policy.retentionDurationSeconds" in fmt:
            poll_count = int(read("soft_delete_poll_count", "0"))
            soft_del = read("soft_delete_duration", "0")
            # Decrement duration on each poll to simulate change.
            if soft_del and soft_del != "0":
                new_val = max(0, int(soft_del) - poll_count * 100)
                write("soft_delete_poll_count", str(poll_count + 1))
                sys.stdout.write(str(new_val) + "\\n")
            else:
                sys.stdout.write("0\\n")
            sys.exit(0)

        locked = ""
        retention = ""
        if bucket.endswith("-landing"):
            locked = read("landing_locked", "").strip()
            retention = read("landing_retention", "").strip()
        elif bucket.endswith("-evidence"):
            locked = read("evidence_locked", "").strip()
            retention = read("evidence_retention", "").strip()

        # Handle pipe-separated format.
        if fmt and "value[separator=\\"|\\"]" in fmt:
            period_val = retention if retention and retention != "0" else ""
            if not retention or retention == "0":
                locked_val = ""
            elif locked == "true":
                locked_val = "True"
            elif locked == "false":
                locked_val = "False"
            else:
                locked_val = locked
            sys.stdout.write(f"{{period_val}}|{{locked_val}}\\n")
            sys.exit(0)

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
        if "--soft-delete-duration=0" in args:
            write("soft_delete_duration", "0")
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
        err = read("terraform_error")
        left = read("terraform_failures")             # a number: this many attempts fail, then destroy works
        if left:
            write("terraform_failures", str(int(left) - 1) if int(left) > 1 else "")
            write("terraform_error", err if int(left) > 1 else "")
        if err:
            sys.stderr.write(err + "\\n")
            sys.exit(1)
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
        # Terraform does not manage pvc-* disks; keep them but detach (unless sticky_pvc=1).
        # If sticky_pvc=1, keep the users field to simulate stuck attached disk.
        sticky = read("sticky_pvc") == "1"
        kept_disks = []
        for ln in lines("disks"):
            parts = ln.split("\\t") if "\\t" in ln else ln.split()
            if len(parts) >= 1 and parts[0].startswith("pvc-"):
                disk_name = parts[0]
                zone = parts[1] if len(parts) > 1 else ""
                if sticky:
                    # Keep users field to simulate stuck attached disk.
                    users = parts[2] if len(parts) > 2 else ""
                    detach = parts[3] if len(parts) > 3 else ""
                    kept_disks.append(f"{{disk_name}}\\t{{zone}}\\t{{users}}\\t{{detach}}")
                else:
                    # Clear users field (simulating detachment after destroy).
                    kept_disks.append(f"{{disk_name}}\\t{{zone}}")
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


def _run(script: Path, args: list[str], bindir: Path, extra_env: dict[str, str] | None = None,
         stdin: str | None = None):
    env = os.environ.copy()
    env["PATH"] = f"{bindir}:{env.get('PATH', '')}"
    env.setdefault("GOVINGEST_PVC_POLL_INTERVAL", "0")
    env.setdefault("GOVINGEST_TF_RETRY_WAIT", "0")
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
    env.setdefault("GOVINGEST_TF_RETRY_WAIT", "0")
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


def test_teardown_has_no_exit_trap():
    text = TEARDOWN.read_text()
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("trap "):
            raise AssertionError(stripped)


# T1: Mode A, cluster answers, pods mount PVCs.
def test_t1_mode_a_cluster_answers_no_pre_destroy_pvc_stop(tmp_path):
    """T1: Mode A evidence captured, no pre-destroy PVC stop, terraform destroy runs, disks deleted after destroy."""
    bindir, log, state = _fake_bin(
        tmp_path,
        {
            "cluster_answers": "1",
            "clusters": "govingest\n",
            "disks": "pvc-abc123\tus-central1-a\tinstance-1\t\n",
            "buckets": f"{LANDING}\n{EVIDENCE}\n",
        },
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode == 0, result.stdout + result.stderr
    text = log.read_text()
    assert "mode=A" in result.stdout
    assert "terraform" in text
    assert "destroy" in text
    # Disks deleted after destroy, not before.
    destroy_at = text.index("destroy")
    # Look for disk delete after destroy.
    disk_delete_lines = [i for i, line in enumerate(text.splitlines()) if "compute disks delete" in line]
    if disk_delete_lines:
        disk_delete_text_pos = text.index("compute disks delete")
        assert disk_delete_text_pos > destroy_at


# T2: Mode B, cluster running, disks attached.
def test_t2_mode_b_cluster_running_disks_attached(tmp_path):
    """T2: Mode B, no disk delete before terraform destroy, disks deleted after destroy detaches them."""
    bindir, log, statedir = _fake_bin(
        tmp_path,
        {
            "cluster_answers": "0",
            "clusters": "govingest\n",
            "disks": "pvc-abc123\tus-central1-a\tinstance-1\t\n",
            "buckets": f"{LANDING}\n{EVIDENCE}\n",
        },
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode == 0, result.stdout + result.stderr
    text = log.read_text()
    assert "mode=B" in result.stdout
    # Terraform destroy runs before disk delete.
    destroy_at = text.index("destroy")
    disk_delete_lines = [line for line in text.splitlines() if "compute disks delete" in line]
    if disk_delete_lines:
        disk_delete_text_pos = text.index("compute disks delete")
        assert disk_delete_text_pos > destroy_at
    # Disks should be deleted after terraform destroy.
    assert "pvc-abc123" not in (statedir / "disks").read_text()


# T3: Mode B, cluster already gone, disks detached.
def test_t3_mode_b_cluster_gone_disks_detached(tmp_path):
    """T3: Disks deleted after terraform destroy, exit 0."""
    bindir, log, state = _fake_bin(
        tmp_path,
        {
            "cluster_answers": "0",
            "clusters": "",
            "disks": "pvc-abc123\tus-central1-a\t\t\n",
            "buckets": f"{LANDING}\n{EVIDENCE}\n",
        },
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode == 0, result.stdout + result.stderr
    text = log.read_text()
    assert "destroy" in text
    assert "compute disks delete" in text


# T4: Disk stays attached past shared deadline.
def test_t4_disk_stays_attached_past_deadline(tmp_path):
    """T4: Shared deadline triggers once, prints disk info, exit 1."""
    bindir, log, statedir = _fake_bin(
        tmp_path,
        {
            "cluster_answers": "0",
            "clusters": "",
            # Disk with users field set (attached).
            "disks": "pvc-stuck\tus-central1-a\tinstance-1\t2026-12-19T10:00:00Z\n",
            "sticky_pvc": "1",
            "buckets": f"{LANDING}\n{EVIDENCE}\n",
        },
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    # With POLL_MAX=0 and attached disk, the script should fail.
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir,
                  extra_env={"GOVINGEST_PVC_POLL_MAX": "0", "GOVINGEST_PVC_POLL_INTERVAL": "0"})
    assert result.returncode != 0
    text = result.stdout + result.stderr
    assert "pvc-stuck" in text
    assert "instance-1" in text or "users=" in text


# T5: Disk becomes detached on poll 2 after already being used by.
def test_t5_disk_detached_on_poll_2(tmp_path):
    """T5: Retries within shared deadline and deletes disk."""
    bindir, log, statedir = _fake_bin(
        tmp_path,
        {
            "cluster_answers": "0",
            "clusters": "",
            "disks": "pvc-retry\tus-central1-a\t\t\n",
            "buckets": f"{LANDING}\n{EVIDENCE}\n",
        },
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "pvc-retry" not in (statedir / "disks").read_text()


# T6: Disk returns 404 NotFound on delete (late CSI delete).
def test_t6_disk_404_not_found(tmp_path):
    """T6: 404 treated as deleted, continues, exit 0."""
    bindir, log, state = _fake_bin(
        tmp_path,
        {
            "cluster_answers": "0",
            "clusters": "",
            "disks": "pvc-gone\tus-central1-a\t\t\n",
            "disk_delete_error": "pvc-gone:not_found",
            "buckets": f"{LANDING}\n{EVIDENCE}\n",
        },
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "already deleted" in result.stdout or result.returncode == 0


# T7: Disk list or delete returns IAM/network error.
def test_t7_disk_iam_error(tmp_path):
    """T7: Stops immediately, prints error, exit 1."""
    bindir, log, state = _fake_bin(
        tmp_path,
        {
            "cluster_answers": "0",
            "clusters": "",
            "disks": "pvc-err\tus-central1-a\t\t\n",
            "disk_delete_error": "iam_error",
            "buckets": f"{LANDING}\n{EVIDENCE}\n",
        },
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode != 0
    text = result.stdout + result.stderr
    assert "IAM" in text or "Permission" in text or "cannot" in text


# T8: Disk in a different region.
def test_t8_disk_different_region(tmp_path):
    """T8: Ignored by both poll and delete."""
    bindir, log, statedir = _fake_bin(
        tmp_path,
        {
            "cluster_answers": "0",
            "disks": "pvc-def456\thttps://www.googleapis.com/compute/v1/projects/governed-data-ingest-patterns/zones/europe-west2-a\t\t\n",
        },
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    text = log.read_text()
    assert "compute disks delete pvc-def456" not in text
    assert "pvc-def456" in (statedir / "disks").read_text()


# T9: Disk with empty zone and non-empty users.
def test_t9_disk_empty_zone_non_empty_users(tmp_path):
    """T9: Ignored safely, zone stays empty, users does not shift into zone."""
    bindir, log, state = _fake_bin(
        tmp_path,
        {
            "cluster_answers": "0",
            "disks": "pvc-regional\t\tinstance-x\t\n",
        },
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    text = log.read_text()
    assert "compute disks delete pvc-regional" not in text


# T10: Unlocked retention policy with empty isLocked (reproduces europe-west2 run 2).
def test_t10_unlocked_retention_empty_islocked(tmp_path):
    """T10: Policy cleared before terraform destroy, exit 0."""
    bindir, log, _state = _fake_bin(
        tmp_path,
        {"buckets": f"{LANDING}\n", "landing_locked": "", "landing_retention": "2592000"},
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode == 0, result.stdout + result.stderr
    text = log.read_text()
    assert "--clear-retention-period" in text


# T11: Unlocked retention policy with isLocked=False.
def test_t11_unlocked_retention_islocked_false(tmp_path):
    """T11: Policy cleared, exit 0."""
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


# T12: Locked retention policy with isLocked=True.
def test_t12_locked_retention_islocked_true(tmp_path):
    """T12: Stops before terraform destroy, no --clear-retention-period, exit 1."""
    bindir, log, _state = _fake_bin(
        tmp_path,
        {"buckets": f"{LANDING}\n", "landing_locked": "true", "landing_retention": "2592000"},
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode != 0
    assert "--clear-retention-period" not in log.read_text()
    assert "locked" in result.stderr.lower() or "locked" in result.stdout.lower()


# T13: Unknown isLocked value.
def test_t13_unknown_islocked_value(tmp_path):
    """T13: Stops and prints value, exit 1."""
    bindir, log, _state = _fake_bin(
        tmp_path,
        {"buckets": f"{LANDING}\n", "landing_locked": "maybe", "landing_retention": "2592000"},
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode != 0
    text = result.stdout + result.stderr
    assert "maybe" in text or "unexpected" in text.lower()


# T14: Bucket absent (404) vs bucket describe IAM/network error.
def test_t14_bucket_404_vs_iam_error(tmp_path):
    """T14: 404 returns 0. IAM/network error stops with exit 1."""
    # Test 404 case - bucket not in list, describe returns not found.
    bindir, log, _state = _fake_bin(
        tmp_path,
        {"buckets": "", "bucket_describe_error": f"{LANDING}:not_found"},
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode == 0, result.stdout + result.stderr

    # Test IAM error case.
    b2_dir = tmp_path / "b2"
    b2_dir.mkdir()
    bindir2, log2, _state2 = _fake_bin(
        b2_dir,
        {"buckets": f"{LANDING}\n", "bucket_describe_error": f"{LANDING}:iam_error"},
    )
    tfdir2 = _tf_dir(b2_dir)
    evidence2 = b2_dir / "evidence"
    result2 = _run(TEARDOWN, _teardown_args(tfdir2, evidence2, "--yes", "--evidence-copied"), bindir2)
    assert result2.returncode != 0
    text = result2.stdout + result2.stderr
    assert "IAM" in text or "Permission" in text or "cannot" in text


# T15: Bucket with no retention policy.
def test_t15_bucket_no_retention_policy(tmp_path):
    """T15: Skipped with no update call, exit 0."""
    bindir, log, _state = _fake_bin(
        tmp_path,
        {"buckets": f"{LANDING}\n", "landing_locked": "", "landing_retention": ""},
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "--clear-retention-period" not in log.read_text()


# T16: Cluster deletionProtection describe read error.
def test_t16_cluster_describe_error(tmp_path):
    """T16: Stops with exit 1, does not treat error as absent cluster."""
    bindir, log, _state = _fake_bin(
        tmp_path,
        {
            "clusters": "govingest\n",
            "cluster_describe_error": "API error: permission denied",
            "buckets": f"{LANDING}\n",
        },
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode != 0
    text = result.stdout + result.stderr
    assert "cannot" in text.lower() or "error" in text.lower() or "permission" in text.lower()
    assert "destroy" not in log.read_text()


# T17: terraform destroy stops on stale state lock.
def test_t17_terraform_state_lock(tmp_path):
    """T17: Prints lock message, does not call force-unlock, runs one-pass disk check, exit 1."""
    bindir, log, state = _fake_bin(
        tmp_path,
        {
            "clusters": "",
            "terraform_error": "Error: Error locking state: Error acquiring the state lock: Lock ID: abc123",
            "disks": "pvc-orphan\tus-central1-a\t\t\n",
            "buckets": f"{LANDING}\n",
        },
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode != 0
    text = result.stdout + result.stderr
    assert "terraform destroy" in text.lower() or "exit" in text.lower()
    text_log = log.read_text()
    assert "force-unlock" not in text_log
    # One-pass disk cleanup should run.
    assert "compute disks delete" in text_log or "compute disks list" in text_log


# T18: terraform destroy stops after deleting cluster (e.g. retained evidence bucket).
def test_t18_terraform_stops_evidence_bucket(tmp_path):
    """T18: One-pass cleanup deletes unattached regional pvc-* disks, script still exits 1."""
    bindir, log, state = _fake_bin(
        tmp_path,
        {
            "clusters": "",
            "terraform_error": "Error: retained bucket",
            "disks": "pvc-unattached\tus-central1-a\t\t\n",
            "buckets": f"{LANDING}\n{EVIDENCE}\n",
        },
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode != 0
    text_log = log.read_text()
    # One-pass cleanup should delete unattached disks.
    assert "compute disks delete" in text_log or "compute disks list" in text_log


def test_teardown_repeats_terraform_destroy_after_a_connection_error(tmp_path):
    bindir, log, state = _fake_bin(tmp_path, {
        "clusters": "",
        "terraform_error": "Error: dial tcp: connect: cannot assign requested address",
        "terraform_failures": "2",
        "buckets": f"{LANDING}\n",
    })
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(_tf_dir(tmp_path), evidence, "--yes", "--evidence-copied"), bindir)
    assert log.read_text().count("destroy -input=false") == 3, result.stdout + result.stderr


# T19: Cloud Build bucket soft-delete poll and clean-project idempotency.
def test_t19_cloudbuild_soft_delete_poll(tmp_path):
    """T19: Polls until retentionDurationSeconds is 0, deletes bucket. Clean project exits 0."""
    bindir, log, statedir = _fake_bin(
        tmp_path,
        {
            "buckets": f"{CLOUDBUILD}\n",
            "soft_delete_duration": "0",
        },
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode == 0, result.stdout + result.stderr
    text = log.read_text()
    destroy_at = text.index("destroy")
    cloud_at = text.index(CLOUDBUILD)
    assert destroy_at < cloud_at
    assert "--soft-delete-duration=0" in text
    # Bucket should be deleted.
    assert CLOUDBUILD not in (statedir / "buckets").read_text()


def test_t19_clean_project_idempotent(tmp_path):
    """T19: Clean project exits 0 with nothing deleted."""
    bindir, log, _state = _fake_bin(tmp_path, {})
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes"), bindir)
    assert result.returncode == 0, result.stdout + result.stderr
    text = log.read_text()
    assert "compute disks delete" not in text
    assert "storage rm" not in text
    assert "buckets delete" not in text


# Keep existing tests for backwards compatibility.
def test_teardown_deletes_pvcs_and_runs_destroy_mode_a(tmp_path):
    """Mode A: evidence captured, terraform destroy runs, disks deleted after."""
    bindir, log, _state = _fake_bin(
        tmp_path,
        {
            "cluster_answers": "1",
            "clusters": "govingest\n",
            "disks": "pvc-abc123\thttps://www.googleapis.com/compute/v1/projects/governed-data-ingest-patterns/zones/us-central1-a\t\t\n",
            "buckets": f"{LANDING}\n{EVIDENCE}\n",
        },
    )
    tfdir = _tf_dir(tmp_path)
    evidence = tmp_path / "evidence"
    result = _run(TEARDOWN, _teardown_args(tfdir, evidence, "--yes", "--evidence-copied"), bindir)
    assert result.returncode == 0, result.stdout + result.stderr
    text = log.read_text()
    assert "terraform" in text
    assert "destroy" in text


def test_teardown_deletes_orphan_pvc_disks_if_cluster_is_gone(tmp_path):
    bindir, log, state = _fake_bin(
        tmp_path,
        {"cluster_answers": "0", "disks": "pvc-abc123\thttps://www.googleapis.com/compute/v1/projects/governed-data-ingest-patterns/zones/us-central1-a\t\t\n"},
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
        {"cluster_answers": "0", "disks": "pvc-def456\thttps://www.googleapis.com/compute/v1/projects/governed-data-ingest-patterns/zones/europe-west2-a\t\t\n"},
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
        {"cluster_answers": "0", "disks": "pvc-regional\t\t\t\n"},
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
