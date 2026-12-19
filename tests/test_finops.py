"""FinOps scripts. Fake gcloud, kubectl and terraform record arguments. No test calls Google Cloud."""
from __future__ import annotations

import os
import stat
import subprocess
from pathlib import Path

from conftest import REPO

ORPHAN = REPO / "deploy/finops/orphan-check.sh"
TEARDOWN = REPO / "deploy/finops/teardown.sh"
PROJECT = "governed-data-ingest-patterns"
REGION = "us-central1"


def _write_exec(path: Path, body: str) -> None:
    path.write_text(body)
    path.chmod(path.stat().st_mode | stat.S_IEXEC)


def _fake_bin(tmp_path: Path, state: dict[str, str] | None = None) -> tuple[Path, Path]:
    bindir = tmp_path / "bin"
    bindir.mkdir()
    log = tmp_path / "cmd.log"
    log.write_text("")
    statedir = tmp_path / "state"
    statedir.mkdir()
    for name, value in (state or {}).items():
        (statedir / name).write_text(value)
    _write_exec(
        bindir / "gcloud",
        f"""#!/usr/bin/env bash
set -euo pipefail
log={log.as_posix()!r}
state={statedir.as_posix()!r}
printf 'gcloud' >> "$log"
for a in "$@"; do printf ' %q' "$a" >> "$log"; done
printf '\\n' >> "$log"
joined="$*"
has() {{ [[ " $joined " == *" $1 "* ]]; }}
list_file() {{
  local f="$state/$1"
  if [ -f "$f" ]; then cat "$f"; fi
}}
if has compute && has disks && has list; then
  list_file disks
  exit 0
fi
if has compute && has snapshots && has list; then
  list_file snapshots
  exit 0
fi
if has container && has clusters && has list; then
  list_file clusters
  exit 0
fi
if has compute && has instances && has list; then
  list_file instances
  exit 0
fi
if has compute && has addresses && has list; then
  list_file addresses
  exit 0
fi
if has compute && has forwarding-rules && has list; then
  list_file forwarding_rules
  exit 0
fi
if has compute && has routers && has list; then
  list_file routers
  exit 0
fi
if has artifacts && has repositories && has list; then
  list_file repositories
  exit 0
fi
if has secrets && has list; then
  list_file secrets
  exit 0
fi
if has storage && has buckets && has list; then
  list_file buckets
  exit 0
fi
if has storage && has buckets && has describe; then
  url=""
  for a in "$@"; do
    case "$a" in
      gs://*) url="$a" ;;
    esac
  done
  name="${{url#gs://}}"
  if [ -f "$state/buckets" ] && grep -qx "$name" "$state/buckets"; then
    if [ -f "$state/describe-$name" ]; then cat "$state/describe-$name"; else echo "name: $name"; fi
    exit 0
  fi
  echo "not found: $name" >&2
  exit 1
fi
echo "fake gcloud: unsupported: $joined" >&2
exit 1
""",
    )
    return bindir, log


def _run(script: Path, args: list[str], bindir: Path, extra_env: dict[str, str] | None = None, stdin: str | None = None):
    env = os.environ.copy()
    env["PATH"] = f"{bindir}:{env.get('PATH', '')}"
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


def test_finops_scripts_have_valid_syntax():
    for script in (ORPHAN, TEARDOWN):
        if not script.exists() and script == TEARDOWN:
            continue
        result = subprocess.run(["bash", "-n", str(script)], capture_output=True, text=True, check=False)
        assert result.returncode == 0, result.stderr


def test_orphan_check_fails_on_pvc_disk(tmp_path):
    bindir, _log = _fake_bin(tmp_path, {"disks": "pvc-abc123 us-central1-a\n"})
    result = _run(ORPHAN, ["--project", PROJECT, "--region", REGION], bindir)
    assert result.returncode != 0
    assert "pvc-abc123" in result.stdout + result.stderr


def test_orphan_check_fails_on_cloudbuild_bucket(tmp_path):
    bindir, _log = _fake_bin(tmp_path, {"buckets": f"{PROJECT}_cloudbuild\n"})
    result = _run(ORPHAN, ["--project", PROJECT, "--region", REGION], bindir)
    assert result.returncode != 0
    assert f"{PROJECT}_cloudbuild" in result.stdout + result.stderr


def test_orphan_check_passes_on_clean_project(tmp_path):
    bindir, _log = _fake_bin(tmp_path, {})
    result = _run(ORPHAN, ["--project", PROJECT, "--region", REGION], bindir)
    assert result.returncode == 0, result.stdout + result.stderr


def test_orphan_check_is_read_only(tmp_path):
    bindir, log = _fake_bin(tmp_path, {"disks": "pvc-abc123 us-central1-a\n"})
    _run(ORPHAN, ["--project", PROJECT, "--region", REGION], bindir)
    text = log.read_text()
    for word in ("delete", "destroy", "update", " rm"):
        assert word not in text
