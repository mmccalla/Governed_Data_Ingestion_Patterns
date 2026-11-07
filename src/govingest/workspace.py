"""Local workspace layout. Each zone maps to an object store prefix in production (Section 6.6)."""
from __future__ import annotations

import json
import os
import secrets as _secrets
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Workspace:
    root: Path

    @classmethod
    def from_env(cls) -> "Workspace":
        return cls(Path(os.environ.get("GOVINGEST_HOME", REPO_ROOT / ".govingest")).resolve())

    def path(self, *parts: str) -> Path:
        p = self.root.joinpath(*parts)
        p.parent.mkdir(parents=True, exist_ok=True)
        return p

    @property
    def landing(self) -> Path: return self._dir("landing")
    @property
    def quarantine(self) -> Path: return self._dir("quarantine")
    @property
    def warehouse(self) -> Path: return self._dir("warehouse")
    @property
    def evidence(self) -> Path: return self._dir("evidence")
    @property
    def catalogue(self) -> Path: return self._dir("catalogue")
    @property
    def buffer(self) -> Path: return self._dir("buffer")
    @property
    def vault(self) -> Path: return self._dir("vault")

    def _dir(self, name: str) -> Path:
        d = self.root / name
        d.mkdir(parents=True, exist_ok=True)
        return d


def uuid7() -> str:
    """UUID version 7 (time ordered). OpenLineage requires a UUID run ID (Section 9.2)."""
    ms = int(time.time() * 1000)
    rand = int.from_bytes(_secrets.token_bytes(10), "big")
    value = (ms & ((1 << 48) - 1)) << 80 | (0x7 << 76) | ((rand >> 62) & 0xFFF) << 64 | (0b10 << 62) | (rand & ((1 << 62) - 1))
    return str(uuid.UUID(int=value))


def utcnow() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def dump_json(path: Path, obj) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2, sort_keys=False, default=str))
