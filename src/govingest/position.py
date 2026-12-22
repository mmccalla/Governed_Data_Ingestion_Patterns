"""SP2 Position Store and key holds in Postgres, with compare-and-set (optimistic concurrency)."""
from __future__ import annotations

import hashlib
import json

import psycopg

DDL = """
create table if not exists govingest_position (
  pipeline_id text primary key, value jsonb, version integer not null, updated_at timestamptz not null default now());
create table if not exists govingest_held_key (
  pipeline_id text not null, key_value text not null, held_at timestamptz not null default now(),
  primary key (pipeline_id, key_value));
"""

# Constant key for the govingest position store DDL advisory lock. The argument of
# pg_advisory_xact_lock is bigint. This key must not collide with another advisory
# lock in the same database. Lakekeeper uses a different database.
DDL_LOCK_KEY = 7_304_911_001


class PositionConflict(Exception):
    pass


def advisory_lock_key(pipeline_id: str, key_value: str) -> int:
    """Deterministic signed 64-bit hash of (pipeline_id, key_value) for pg_advisory_lock."""
    digest = hashlib.sha256(f"{pipeline_id}\0{key_value}".encode()).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


class PositionStore:
    def __init__(self, dsn: str):
        self.dsn = dsn
        with psycopg.connect(dsn, autocommit=True) as c:
            with c.transaction():
                c.execute("select pg_advisory_xact_lock(%s)", (DDL_LOCK_KEY,))
                c.execute(DDL)

    def _conn(self):
        return psycopg.connect(self.dsn)

    def get(self, pipeline_id: str) -> tuple[object, int]:
        with self._conn() as c:
            row = c.execute("select value, version from govingest_position where pipeline_id = %s",
                (pipeline_id,)).fetchone()
        return (row[0], row[1]) if row else (None, 0)

    def compare_and_set(self, pipeline_id: str, expected_version: int, value: object) -> int:
        """Write only if the stored version is still the expected version (Section 9.3, step B12)."""
        return self.compare_and_set_with_holds(pipeline_id, expected_version, value, set())

    def compare_and_set_with_holds(self, pipeline_id: str, expected_version: int, value: object,
                                   new_holds: set[str], release_key: str | None = None) -> int:
        """Update the position, insert new holds, and optionally delete one hold in one transaction."""
        payload = json.dumps(value, default=str)
        with self._conn() as c:
            with c.transaction():
                if expected_version == 0:
                    cur = c.execute("insert into govingest_position (pipeline_id, value, version) values (%s, %s, 1) "
                                    "on conflict (pipeline_id) do nothing", (pipeline_id, payload))
                else:
                    cur = c.execute(
                        "update govingest_position set value = %s, version = version + 1, "
                        "updated_at = now() where pipeline_id = %s and version = %s",
                        (payload, pipeline_id, expected_version))
                if cur.rowcount != 1:
                    raise PositionConflict(pipeline_id)
                if new_holds:
                    c.cursor().executemany(
                        "insert into govingest_held_key (pipeline_id, key_value) values (%s, %s) "
                        "on conflict do nothing",
                        [(pipeline_id, v) for v in sorted(new_holds)])
                if release_key is not None:
                    c.execute("delete from govingest_held_key where pipeline_id = %s and key_value = %s",
                              (pipeline_id, release_key))
        return expected_version + 1

    def acquire_key_lock(self, pipeline_id: str, key_value: str):
        """Hold a session advisory lock for one pipeline key. The caller must close the connection."""
        conn = self._conn()
        conn.execute("select pg_advisory_lock(%s)", (advisory_lock_key(pipeline_id, key_value),))
        return conn

    def release_key_lock(self, conn, pipeline_id: str, key_value: str) -> None:
        try:
            conn.execute("select pg_advisory_unlock(%s)", (advisory_lock_key(pipeline_id, key_value),))
        finally:
            conn.close()

    # D14 key hold: later events for a held key wait until the data owner releases the key.
    def held_keys(self, pipeline_id: str) -> set[str]:
        with self._conn() as c:
            return {r[0] for r in c.execute("select key_value from govingest_held_key where pipeline_id = %s",
                (pipeline_id,))}

    def hold(self, pipeline_id: str, values: set[str]) -> None:
        with self._conn() as c:
            c.cursor().executemany("insert into govingest_held_key (pipeline_id, key_value) values (%s, %s) "
                                   "on conflict do nothing", [(pipeline_id, v) for v in sorted(values)])

    def release(self, pipeline_id: str, value: str) -> list[str]:
        with self._conn() as c:
            c.execute("delete from govingest_held_key where pipeline_id = %s and key_value = %s", (pipeline_id, value))
        return sorted(self.held_keys(pipeline_id))
