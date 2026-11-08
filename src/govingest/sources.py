"""Source file systems for AQ1: SFTP, or an object store URL (s3://, gs://, az://, file://).

SFTP checks the server host key against a known_hosts line from the secret store. An unknown or changed
host key stops the run (no trust on first use)."""
from __future__ import annotations

import fnmatch
import io
from urllib.parse import unquote, urlparse

from .platform import Store


class SftpSource:
    def __init__(self, url: str, secret):
        import paramiko
        u = urlparse(url)
        self.root = unquote(u.path) or "/"
        client = paramiko.SSHClient()
        client.set_missing_host_key_policy(paramiko.RejectPolicy())
        host_keys = client.get_host_keys()
        for line in secret("host_key").splitlines():
            entry = paramiko.hostkeys.HostKeyEntry.from_line(line)
            if entry:
                for name in entry.hostnames:
                    host_keys.add(name, entry.key.get_name(), entry.key)
        auth = secret("credential")
        kwargs = {"username": u.username, "port": u.port or 22, "allow_agent": False, "look_for_keys": False,
                  "timeout": 30}
        if "PRIVATE KEY" in auth:
            kwargs["pkey"] = paramiko.PKey.from_private_key(io.StringIO(auth))
        else:
            kwargs["password"] = auth
        client.connect(u.hostname, **kwargs)
        self.client, self.sftp = client, client.open_sftp()

    def list(self, pattern: str) -> list[str]:
        import stat
        out, stack = [], [""]
        while stack:
            rel = stack.pop()
            for a in self.sftp.listdir_attr(f"{self.root.rstrip('/')}/{rel}".rstrip("/") or "/"):
                child = f"{rel}/{a.filename}".lstrip("/")
                if stat.S_ISDIR(a.st_mode):
                    stack.append(child)
                elif fnmatch.fnmatch(a.filename, pattern) or a.filename.endswith(".ctl"):
                    out.append(child)
        return sorted(out)

    def read(self, key: str) -> bytes:
        with self.sftp.open(f"{self.root.rstrip('/')}/{key}", "rb") as fh:
            return fh.read()

    def close(self) -> None:
        self.client.close()


class StoreSource:
    def __init__(self, url: str):
        self.store = Store(url if "://" in url else "file://" + url)

    def list(self, pattern: str) -> list[str]:
        return [k for k in self.store.list() if fnmatch.fnmatch(k.rsplit("/", 1)[-1], pattern) or k.endswith(".ctl")]

    def read(self, key: str) -> bytes:
        return self.store.get(key)

    def close(self) -> None:
        pass


def open_source(url: str, secret):
    return SftpSource(url, secret) if url.startswith("sftp://") else StoreSource(url)
