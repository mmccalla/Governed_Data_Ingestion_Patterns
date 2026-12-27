"""A real SFTP server (asyncssh) that serves one folder, for P1 tests. It stands in for a supplier server.

The server has its own Ed25519 host key. The client must have that key in its known_hosts secret."""
from __future__ import annotations

import asyncio
import os
import threading
from pathlib import Path

import asyncssh

USER, PASSWORD = "govingest", os.environ.get("SIM_SFTP_PASSWORD", "sftp-test-password")


class _Server(asyncssh.SSHServer):
    def begin_auth(self, username):
        return True

    def password_auth_supported(self):
        return True

    def validate_password(self, username, password):
        return username == USER and password == PASSWORD


class SftpServer:
    def __init__(self, root: Path, host: str = "127.0.0.1", port: int = 0, key=None):
        self.root, self.host, self.port = root, host, port
        self.key = key or asyncssh.generate_private_key("ssh-ed25519")
        self.loop = asyncio.new_event_loop()
        self.ready = threading.Event()
        threading.Thread(target=self._run, daemon=True).start()
        self.ready.wait(10)

    def _run(self):
        asyncio.set_event_loop(self.loop)

        async def start():
            self.acceptor = await asyncssh.listen(
                self.host, self.port, server_host_keys=[self.key], server_factory=_Server,
                sftp_factory=lambda chan: asyncssh.SFTPServer(chan, chroot=str(self.root).encode()))
            self.port = self.acceptor.sockets[0].getsockname()[1]
            self.ready.set()
        self.loop.run_until_complete(start())
        self.loop.run_forever()

    @property
    def url(self) -> str:
        return f"sftp://{USER}@127.0.0.1:{self.port}/"

    @property
    def known_hosts(self) -> str:
        return f"[127.0.0.1]:{self.port} " + self.key.export_public_key("openssh").decode().strip()

    def close(self):
        self.loop.call_soon_threadsafe(self.acceptor.close)
        self.loop.call_soon_threadsafe(self.loop.stop)
