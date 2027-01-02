"""SP2 Position Store and key holds in Postgres, with compare-and-set (optimistic concurrency)."""
from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator
from contextlib import contextmanager

import psycopg

DDL = """
create table if not exists govingest_position (
  pipeline_id text primary key, value jsonb, version integer not null, updated_at timestamptz not null default now());
create table if not exists govingest_held_key (
  pipeline_id text not null, key_value text not null, held_at timestamptz not null default now(),
  primary key (pipeline_id, key_value));
create table if not exists govingest_evidence_head (
  pipeline_id text primary key, sequence bigint not null check (sequence >= 0),
  record_hash text not null check (length(record_hash) = 64));
create table if not exists govingest_evidence_pending (
  pipeline_id text primary key, sequence bigint not null check (sequence >= 0),
  record_hash text not null check (length(record_hash) = 64));
alter table govingest_evidence_pending add column if not exists payload jsonb;
create table if not exists govingest_release (
  pipeline_id text not null, run_id text not null, intent jsonb not null,
  state text not null check (state in ('prepared', 'committed', 'revoked')),
  committed_at timestamptz, primary key (pipeline_id, run_id));
create unique index if not exists govingest_release_one_pending on govingest_release (pipeline_id)
  where state = 'prepared';
create table if not exists govingest_erasure_work (
  pipeline_id text primary key, work jsonb not null);
create table if not exists govingest_erasure_key (
  pipeline_id text not null, key_token text not null, primary key (pipeline_id, key_token));
create table if not exists govingest_cdc_head (
  pipeline_id text not null, key_token text not null, lsn numeric(20,0) not null check (lsn >= 0),
  event_digest text not null, primary key (pipeline_id, key_token));
"""

# Constant key for the govingest position store DDL advisory lock. The argument of
# pg_advisory_xact_lock is bigint. This key must not collide with another advisory
# lock in the same database. Lakekeeper uses a different database.
DDL_LOCK_KEY = 7_304_911_001
RESTORE_CAPTURE_LOCK_KEY = 7_304_911_002


class PositionConflict(Exception):
    pass


def advisory_lock_key(pipeline_id: str) -> int:
    """Deterministic signed 64-bit hash of pipeline_id for pg_advisory_lock."""
    digest = hashlib.sha256(pipeline_id.encode()).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


class PositionStore:
    def __init__(self, dsn: str):
        self.dsn = dsn
        with psycopg.connect(dsn, autocommit=True) as c:
            with c.transaction():
                c.execute("select pg_advisory_xact_lock_shared(%s)", (RESTORE_CAPTURE_LOCK_KEY,))
                c.execute("select pg_advisory_xact_lock(%s)", (DDL_LOCK_KEY,))
                c.execute(DDL)

    def _conn(self):
        return psycopg.connect(self.dsn)

    @contextmanager
    def _write_conn(self) -> Iterator[psycopg.Connection]:
        """Synchronise this mutation transaction with a short restore-point capture."""
        with self._conn() as c:
            c.execute("select pg_advisory_xact_lock_shared(%s)", (RESTORE_CAPTURE_LOCK_KEY,))
            yield c

    def get(self, pipeline_id: str) -> tuple[object, int]:
        with self._conn() as c:
            row = c.execute("select value, version from govingest_position where pipeline_id = %s",
                (pipeline_id,)).fetchone()
        return (row[0], row[1]) if row else (None, 0)

    def compare_and_set(self, pipeline_id: str, expected_version: int, value: object) -> int:
        """Write only if the stored version is still the expected version (Section 9.3, step B12)."""
        return self.compare_and_set_with_holds(pipeline_id, expected_version, value, set())

    def compare_and_set_with_holds(self, pipeline_id: str, expected_version: int, value: object,
                                   new_holds: set[str], release_key: str | None = None,
                                   release_run_id: str | None = None, authorization: dict | None = None) -> int:
        """Update the position, insert new holds, and optionally delete one hold in one transaction."""
        payload = json.dumps(value, default=str)
        with self._write_conn() as c:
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
                if release_run_id is not None:
                    released = c.execute(
                        "update govingest_release set state = 'committed', committed_at = now(), "
                        "intent = intent || %s::jsonb "
                        "where pipeline_id = %s and run_id = %s and state = 'prepared' "
                        "and (intent->>'version')::integer = %s and intent->'position' = %s::jsonb "
                        "and intent->'holds' = %s::jsonb and intent->'release_key' = %s::jsonb returning intent",
                        (json.dumps({"authorization": authorization} if authorization else {}),
                         pipeline_id, release_run_id, expected_version, payload,
                         json.dumps(sorted(new_holds)), json.dumps(release_key)))
                    if released.rowcount != 1:
                        raise PositionConflict(f"missing or stale release intent: {pipeline_id}")
                    intent = released.fetchone()
                    work = c.execute("select work from govingest_erasure_work where pipeline_id=%s for update",
                                     (pipeline_id,)).fetchone()
                    if work:
                        if not intent or not work[0].get("clean") or not intent[0]["record"].get("carried_from_run_id"):
                            raise PositionConflict("erasure pending")
                        c.execute("delete from govingest_erasure_work where pipeline_id=%s", (pipeline_id,))
                    for token, head in (intent[0].get("cdc_heads", {}) if intent else {}).items():
                        updated = c.execute(
                            "insert into govingest_cdc_head values (%s, %s, %s, %s) "
                            "on conflict (pipeline_id, key_token) do update "
                            "set lsn = excluded.lsn, event_digest = excluded.event_digest "
                            "where govingest_cdc_head.lsn <= excluded.lsn",
                            (pipeline_id, token, head["lsn"], head["digest"]))
                        if updated.rowcount != 1:
                            raise PositionConflict("stale CDC head")
        return expected_version + 1

    def prepare_release(self, pipeline_id: str, run_id: str, intent: dict) -> None:
        """Write the candidate and exact intended checkpoint before changing Iceberg main."""
        with self._write_conn() as c:
            c.execute("insert into govingest_release (pipeline_id, run_id, intent, state) "
                      "values (%s, %s, %s, 'prepared')",
                      (pipeline_id, run_id, json.dumps(intent, default=str)))

    def pending_release(self, pipeline_id: str) -> dict | None:
        with self._conn() as c:
            row = c.execute("select run_id, intent from govingest_release "
                            "where pipeline_id = %s and state = 'prepared'", (pipeline_id,)).fetchone()
        return {**row[1], "run_id": row[0]} if row else None

    def stream_matches(self, pipeline_id: str, stream: str) -> bool:
        with self._conn() as c:
            row = c.execute("select intent->>'stream' from govingest_release where pipeline_id=%s "
                            "and committed_at is not null order by (intent->>'version')::integer desc limit 1",
                            (pipeline_id,)).fetchone()
        return (row[0] is None or row[0] == stream) if row else self.get(pipeline_id)[1] == 0

    def received(self, pipeline_id: str) -> int:
        """Count only data runs that actually committed, including later redactions."""
        with self._conn() as c:
            row = c.execute("select coalesce(sum((intent->'record'->>'count_received')::bigint),0) "
                            "from govingest_release where pipeline_id=%s and committed_at is not null "
                            "and coalesce(intent->>'kind','data')='data'", (pipeline_id,)).fetchone()
        return int(row[0]) if row else 0

    def authorizations(self) -> dict:
        """Include revoked data releases for historical decision verification."""
        with self._conn() as c:
            rows = c.execute("select pipeline_id, run_id, intent from govingest_release "
                             "where committed_at is not null and coalesce(intent->>'kind','data')='data'")
            return {(pipeline, run): intent for pipeline, run, intent in rows}

    def committed_release(self, pipeline_id: str) -> dict | None:
        """The consumer pointer, not a synonym for whatever Iceberg main currently contains."""
        with self._conn() as c:
            row = c.execute("select run_id, intent from govingest_release where pipeline_id = %s "
                            "and state = 'committed' and coalesce(intent->>'kind', 'data') = 'data' "
                            "order by (intent->>'version')::integer desc limit 1",
                            (pipeline_id,)).fetchone()
        return {**row[1], "run_id": row[0]} if row else None

    def last_data_release(self, pipeline_id: str) -> dict | None:
        """The newest data release that was committed at some time. An erasure can have revoked it since."""
        with self._conn() as c:
            row = c.execute("select run_id, intent from govingest_release where pipeline_id = %s "
                            "and committed_at is not null and coalesce(intent->>'kind', 'data') = 'data' "
                            "order by (intent->>'version')::integer desc limit 1",
                            (pipeline_id,)).fetchone()
        return {**row[1], "run_id": row[0]} if row else None

    def revoke_pending(self, pipeline_id: str, run_id: str) -> None:
        """Close an abandoned candidate. The position does not move, so the next run reads the source again."""
        with self._write_conn() as c:
            c.execute("update govingest_release set state = 'revoked' where pipeline_id = %s and run_id = %s "
                      "and state = 'prepared'", (pipeline_id, run_id))

    def is_release_committed(self, pipeline_id: str, run_id: str) -> bool:
        with self._conn() as c:
            return c.execute("select 1 from govingest_release where pipeline_id = %s "
                             "and run_id = %s and state = 'committed'", (pipeline_id, run_id)).fetchone() is not None

    def erasure_work(self, pipeline_id: str) -> dict | None:
        with self._conn() as c:
            row = c.execute("select work from govingest_erasure_work where pipeline_id=%s", (pipeline_id,)).fetchone()
        return row[0] if row else None

    def erasure_phase(self, pipeline_id: str, work: dict | None) -> None:
        """Called under the pipeline lock. No plaintext subject keys are persisted."""
        with self._write_conn() as c:
            if work is None:
                c.execute("delete from govingest_erasure_work where pipeline_id=%s", (pipeline_id,))
            else:
                c.execute("update govingest_erasure_work set work=%s where pipeline_id=%s",
                          (json.dumps(work), pipeline_id))

    def suppress_and_revoke(self, pipeline_id: str, key_token: str) -> None:
        """Deny serving stale releases immediately and persist pseudonymous replay suppression."""
        with self._write_conn() as c:
            c.execute("insert into govingest_erasure_work values (%s,%s) on conflict do nothing",
                      (pipeline_id, json.dumps({"token": key_token})))
            c.execute("insert into govingest_erasure_key values (%s, %s) on conflict do nothing",
                      (pipeline_id, key_token))
            c.execute("update govingest_release set state = 'revoked' where pipeline_id = %s "
                      "and state in ('prepared', 'committed')", (pipeline_id,))

    def suppressed_tokens(self, pipeline_id: str, tokens: list[str]) -> set[str]:
        if not tokens:
            return set()
        with self._conn() as c:
            return {r[0] for r in c.execute("select key_token from govingest_erasure_key "
                                            "where pipeline_id = %s and key_token = any(%s)",
                                            (pipeline_id, tokens))}

    def cdc_heads(self, pipeline_id: str, tokens: list[str]) -> dict:
        if not tokens:
            return {}
        with self._conn() as c:
            return {r[0]: {"lsn": int(r[1]), "digest": r[2]} for r in c.execute(
                "select key_token, lsn, event_digest from govingest_cdc_head "
                "where pipeline_id = %s and key_token = any(%s)", (pipeline_id, tokens))}

    def evidence_heads(self) -> dict[str, tuple[int, str]]:
        """Read an independent inventory of recorded chains, not the object-store listing."""
        with self._conn() as c:
            return {r[0]: (r[1], r[2]) for r in c.execute(
                "select pipeline_id, sequence, record_hash from govingest_evidence_head")}

    def announce_evidence(self, pipeline_id: str, entry: dict) -> None:
        """Persist the exact next entry before attempting conditional object creation."""
        with self._write_conn() as c:
            c.execute("insert into govingest_evidence_pending (pipeline_id,sequence,record_hash,payload) "
                      "values (%s,%s,%s,%s)", (pipeline_id, entry["sequence"], entry["record_hash"],
                                               json.dumps(entry, default=str)))

    def outbox(self, pipeline_id: str) -> dict | None:
        with self._write_conn() as c:
            # Previous versions retained the last acknowledged hash indefinitely.
            c.execute("delete from govingest_evidence_pending p using govingest_evidence_head h "
                      "where p.pipeline_id=%s and h.pipeline_id=p.pipeline_id and p.payload is null "
                      "and p.sequence=h.sequence and p.record_hash=h.record_hash", (pipeline_id,))
            row = c.execute("select payload from govingest_evidence_pending where pipeline_id=%s",
                            (pipeline_id,)).fetchone()
        if row and not row[0]:
            raise PositionConflict("unresolved legacy evidence announcement")
        return row[0] if row else None

    def announced_evidence(self, pipeline_id: str) -> tuple[int, str] | None:
        with self._conn() as c:
            row = c.execute("select sequence, record_hash from govingest_evidence_pending where pipeline_id = %s",
                            (pipeline_id,)).fetchone()
        return (row[0], row[1]) if row else None

    def advance_evidence_head(self, pipeline_id: str, previous: tuple[int, str] | None,
                              digest: str) -> None:
        with self._write_conn() as c:
            if previous is None:
                cur = c.execute(
                    "insert into govingest_evidence_head values (%s, 0, %s) on conflict do nothing",
                    (pipeline_id, digest))
            else:
                cur = c.execute(
                    "update govingest_evidence_head set sequence = sequence + 1, record_hash = %s "
                    "where pipeline_id = %s and sequence = %s and record_hash = %s",
                    (digest, pipeline_id, *previous))
            if cur.rowcount != 1:
                raise PositionConflict(f"evidence head conflict: {pipeline_id}")
            deleted = c.execute("delete from govingest_evidence_pending where pipeline_id=%s and record_hash=%s "
                                "and sequence=%s", (pipeline_id, digest, previous[0] + 1 if previous else 0))
            if deleted.rowcount != 1:
                raise PositionConflict("evidence outbox mismatch")

    @contextmanager
    def pipeline_lock(self, pipeline_id: str) -> Iterator[None]:
        """Hold a session advisory lock for one pipeline. The close of the connection releases the lock.
        With autocommit, no transaction stays open during the run."""
        conn = psycopg.connect(self.dsn, autocommit=True)
        try:
            conn.execute("select pg_advisory_lock(%s)", (advisory_lock_key(pipeline_id),))
            yield
        finally:
            conn.close()

    # D14 key hold: later events for a held key wait until the data owner releases the key.
    def held_keys(self, pipeline_id: str) -> set[str]:
        with self._conn() as c:
            return {r[0] for r in c.execute("select key_value from govingest_held_key where pipeline_id = %s",
                (pipeline_id,))}

    def hold(self, pipeline_id: str, values: set[str]) -> None:
        with self._write_conn() as c:
            c.cursor().executemany("insert into govingest_held_key (pipeline_id, key_value) values (%s, %s) "
                                   "on conflict do nothing", [(pipeline_id, v) for v in sorted(values)])

    def release(self, pipeline_id: str, value: str) -> list[str]:
        with self._write_conn() as c:
            c.execute("delete from govingest_held_key where pipeline_id = %s and key_value = %s", (pipeline_id, value))
        return sorted(self.held_keys(pipeline_id))
