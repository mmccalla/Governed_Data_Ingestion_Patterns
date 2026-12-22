"""Test fixtures with real services. No mocks of platform services.

Service       In CI (tests/compose.yaml)                 On a developer machine without Docker
Postgres      GOVINGEST_TEST_PG_DSN                      local PostgreSQL binaries (initdb, pg_ctl)
Kafka         GOVINGEST_TEST_KAFKA_BOOTSTRAP             skip, or any Kafka-protocol broker you start
Debezium      GOVINGEST_TEST_CONNECT_URL + _OMS_DSN       skip
S3 / MinIO    GOVINGEST_TEST_S3_ENDPOINT                 skip (the file:// store uses the same obstore code)
SFTP          in-process asyncssh server (real SSH and SFTP protocol, host key checked)
"""
import glob
import os
import shutil
import socket
import subprocess  # nosec B404
import time
import uuid
from pathlib import Path

import psycopg
import pytest

from govingest.platform import Platform

REPO = Path(__file__).resolve().parents[1]
TOKEN_KEY = "test-tokenisation-key"


def require_or_skip(condition: bool, reason: str) -> None:
    """Skip or fail depending on strict mode.

    When GOVINGEST_REQUIRE_ALL_SERVICES=1, fail with pytest.fail.
    Otherwise skip with pytest.skip.
    """
    if condition:
        return
    if os.environ.get("GOVINGEST_REQUIRE_ALL_SERVICES") == "1":
        pytest.fail(f"strict G8 mode: {reason}")
    pytest.skip(reason)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def pg_server():
    if dsn := os.environ.get("GOVINGEST_TEST_PG_DSN"):
        yield dsn
        return
    pg_ctl = shutil.which("pg_ctl")
    bins = sorted(glob.glob("/usr/lib/postgresql/*/bin")) or ([str(Path(pg_ctl).parent)] if pg_ctl else [])
    require_or_skip(bool(bins), "no Postgres: set GOVINGEST_TEST_PG_DSN or install PostgreSQL")
    bindir = bins[-1]
    import tempfile
    base = Path(tempfile.mkdtemp(prefix="govingest-pg-"))
    base.chmod(0o755)                                  # the server runs as a non-root user
    data = base / "data"
    port = _free_port()
    as_user = ["runuser", "-u", "nobody", "--"] if os.geteuid() == 0 else []
    data.mkdir()
    if as_user:
        shutil.chown(data, "nobody")
    subprocess.run(as_user + [f"{bindir}/initdb", "-D", str(data), "-A", "trust", "-U", "postgres"],
                   check=True, capture_output=True)
    opts = f"-p {port} -k {data} -c listen_addresses=127.0.0.1 -c wal_level=logical -c fsync=off"
    subprocess.run(as_user + [f"{bindir}/pg_ctl", "-D", str(data), "-o", opts, "-l",
                              str(data / "server.log"), "-w", "start"],
                   check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    yield f"postgresql://postgres@127.0.0.1:{port}/postgres"
    subprocess.run(as_user + [f"{bindir}/pg_ctl", "-D", str(data), "-m", "immediate", "stop"], capture_output=True)
    shutil.rmtree(base, ignore_errors=True)


def new_database(server_dsn: str) -> str:
    name = "t_" + uuid.uuid4().hex[:12]
    with psycopg.connect(server_dsn, autocommit=True) as c:
        c.execute(f'create database "{name}"')
    return server_dsn.rsplit("/", 1)[0] + "/" + name


@pytest.fixture()
def plat(tmp_path, monkeypatch, pg_server):
    """A complete platform for one test: own database, own object store root, own topic prefix."""
    dsn = new_database(pg_server)
    secrets_dir = tmp_path / "secrets"
    secrets_dir.mkdir()
    (secrets_dir / "prod.platform.tokenisation-key").write_text(TOKEN_KEY)
    env = {
        "GOVINGEST_STORE_URL": f"file://{tmp_path / 'store'}",
        "GOVINGEST_POSITION_DSN": dsn,
        "GOVINGEST_SECRETS_DIR": str(secrets_dir),
        "GOVINGEST_TOPIC_PREFIX": f"t{uuid.uuid4().hex[:8]}-",
        "GOVINGEST_REGION": "local",
        "PYICEBERG_CATALOG__GOVINGEST__TYPE": "sql",
        "PYICEBERG_CATALOG__GOVINGEST__URI": dsn.replace("postgresql://", "postgresql+psycopg2://"),
        "PYICEBERG_CATALOG__GOVINGEST__WAREHOUSE": f"file://{tmp_path / 'warehouse'}",
    }
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    if kafka := os.environ.get("GOVINGEST_TEST_KAFKA_BOOTSTRAP"):
        monkeypatch.setenv("GOVINGEST_KAFKA_BOOTSTRAP", kafka)
    p = Platform.from_env()
    p.tmp = tmp_path
    return p


def put_secret(plat: Platform, ref: str, value: str) -> None:
    (plat.secrets_dir / ref.replace("/", ".")).write_text(value)


@pytest.fixture()
def kafka(plat):
    require_or_skip("bootstrap.servers" in plat.kafka, "no Kafka: set GOVINGEST_TEST_KAFKA_BOOTSTRAP")
    return plat.kafka


def spec(rel: str) -> str:
    return str(REPO / "products" / rel)


def table_rows(plat, table: str) -> list[dict]:
    from govingest import trusted
    return trusted.catalog(plat).load_table(trusted.ident(table)).scan().to_arrow().to_pylist()


def rows_or_none(plat, table: str):
    from pyiceberg.exceptions import NoSuchTableError
    try:
        return table_rows(plat, table)
    except NoSuchTableError:
        return None


def wait_for(predicate, timeout=60.0, interval=0.5):
    end = time.time() + timeout
    while time.time() < end:
        if predicate():
            return True
        time.sleep(interval)
    return False
