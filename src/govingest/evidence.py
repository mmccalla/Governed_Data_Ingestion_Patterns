"""GV1 Evidence Recorder: OpenLineage run events plus a hash-chained evidence record (T6, D19)."""
from __future__ import annotations

import hashlib
import json
import os
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager

import attr
import psycopg
from obstore.exceptions import NotFoundError
from openlineage.client import OpenLineageClient
from openlineage.client.event_v2 import InputDataset, Job, OutputDataset, Run, RunEvent, RunState
from openlineage.client.facet_v2 import (
    RunFacet,
    data_quality_assertions_dataset,
    error_message_run,
    output_statistics_output_dataset,
    ownership_job,
    schema_dataset,
)
from openlineage.client.serde import Serde
from openlineage.client.transport import Transport

from .contract import Contract
from .platform import Platform, Store, utcnow
from .position import PositionStore, advisory_lock_key

PRODUCER = "https://example.org/govingest/1.0.0"


@attr.define
class TrustCriteriaRunFacet(RunFacet):
    """Custom run facet of this document: one result for each trust criterion T1 to T8."""
    criteria: dict = attr.field(factory=dict)
    policy_decision_id: str | None = attr.field(default=None)
    snapshot_id: str | None = attr.field(default=None)

    @staticmethod
    def _get_schema() -> str:
        return "https://example.org/govingest/facets/TrustCriteriaRunFacet.json"


@attr.define
class PostPublishErrorRunFacet(RunFacet):
    """Custom run facet: Iceberg main published, then step 11 or step 12 failed."""
    error: str = attr.field(default="")

    @staticmethod
    def _get_schema() -> str:
        return "https://example.org/govingest/facets/PostPublishErrorRunFacet.json"


class ObjectStoreTransport(Transport):
    """Write each OpenLineage event once to the evidence zone: openlineage/<job>/<runId>/<eventType>.json."""
    kind = "govingest-object-store"

    def __init__(self, store: Store):
        self.store = store

    def emit(self, event):
        key = f"openlineage/{event.job.name}/{event.run.runId}/{event.eventType.value}.json"
        self.store.create(key, Serde.to_json(event).encode())


class Recorder:
    def __init__(self, plat: Platform):
        self.plat = plat
        self.client = OpenLineageClient(transport=ObjectStoreTransport(plat.evidence))
        self.extra = []
        if url := os.environ.get("OPENLINEAGE_URL"):          # OpenMetadata or Marquez lineage API
            from openlineage.client.transport.http import HttpConfig, HttpTransport
            self.extra.append(OpenLineageClient(transport=HttpTransport(HttpConfig(url=url))))

    def _emit(self, ev: RunEvent) -> None:
        self.client.emit(ev)
        for c in self.extra:                                   # a copy for a catalogue: it must not stop the run
            try:
                c.emit(ev)
            except Exception as e:
                print(f"lineage endpoint refused {ev.eventType}: {type(e).__name__}: {e}", file=sys.stderr)

    def start(self, run_id: str, pipeline_id: str, owner: str) -> str:
        """Emit the START event and return the object key for verification."""
        key = f"openlineage/{pipeline_id}/{run_id}/START.json"
        job = Job(namespace=self.plat.namespace, name=pipeline_id,
                  facets={"ownership": ownership_job.OwnershipJobFacet(owners=[ownership_job.Owner(name=owner,
                      type="DATA_OWNER")])})
        self._emit(RunEvent(eventType=RunState.START, eventTime=utcnow(), run=Run(runId=run_id), job=job,
            producer=PRODUCER))
        return key

    def verify_start(self, key: str, run_id: str, pipeline_id: str) -> bool:
        if not key:
            return False
        try:
            event = json.loads(self.plat.evidence.get(key))
            return (event["eventType"] == "START" and event["run"]["runId"] == run_id
                    and event["job"]["name"] == pipeline_id
                    and event["job"]["namespace"] == self.plat.namespace)
        except (OSError, ValueError, KeyError, TypeError, NotFoundError):
            return False

    def complete(self, run_id: str, pipeline_id: str, contract: Contract, landing_prefix: str, table: str,
                 assertions: list[dict], rows_written: int, criteria: dict, decision_id: str | None,
                 post_publish_error: str | None = None, snapshot_id: int | None = None) -> dict:
        inputs = [InputDataset(namespace=_ns(landing_prefix), name=_name(landing_prefix), inputFacets={
            "dataQualityAssertions": data_quality_assertions_dataset.DataQualityAssertionsDatasetFacet(assertions=[
                data_quality_assertions_dataset.Assertion(assertion=a["assertion"], success=bool(a["success"]),
                                                          column=a.get("column"), actual=a.get("actual"))
                for a in assertions])})]
        outputs = [OutputDataset(namespace=os.environ.get("GOVINGEST_LINEAGE_TABLE_NAMESPACE", "iceberg://govingest"),
            name=table, facets={
            "schema": schema_dataset.SchemaDatasetFacet(fields=[
                schema_dataset.SchemaDatasetFacetFields(name=f.name, type=f.physical_type or f.logical_type)
                for f in contract.trusted_fields()])},
            outputFacets={"outputStatistics":
                output_statistics_output_dataset.OutputStatisticsOutputDatasetFacet(rowCount=rows_written)})]
        facets: dict[str, RunFacet] = {
            "trustCriteria": TrustCriteriaRunFacet(criteria=criteria, policy_decision_id=decision_id,
                snapshot_id=str(snapshot_id) if snapshot_id is not None else None)}
        if post_publish_error:
            facets["govingestPostPublishError"] = PostPublishErrorRunFacet(error=post_publish_error)
        ev = RunEvent(eventType=RunState.COMPLETE, eventTime=utcnow(),
                      run=Run(runId=run_id, facets=facets),
                      job=Job(namespace=self.plat.namespace, name=pipeline_id), inputs=inputs, outputs=outputs,
                      producer=PRODUCER)
        self._emit(ev)
        return {"eventType": "COMPLETE", "runId": run_id}

    def verify_complete(self, run_id: str, pipeline_id: str, table: str, snapshot_id: int,
                        decision_id: str, criteria: dict) -> bool:
        try:
            event = json.loads(self.plat.evidence.get(f"openlineage/{pipeline_id}/{run_id}/COMPLETE.json"))
            facet = event["run"]["facets"]["trustCriteria"]
            return (event["eventType"] == "COMPLETE" and event["run"]["runId"] == run_id
                    and event["job"]["name"] == pipeline_id and event["job"]["namespace"] == self.plat.namespace
                    and [o["name"] for o in event["outputs"]] == [table]
                    and facet["snapshot_id"] == str(snapshot_id)
                    and facet["policy_decision_id"] == decision_id and facet["criteria"] == criteria)
        except (OSError, ValueError, KeyError, TypeError, NotFoundError):
            return False

    def existing_record(self, pipeline_id: str, run_id: str) -> dict | None:
        """The anchored record of one run. An announced record without an anchor is not evidence yet."""
        entries, _ = self._anchored(pipeline_id)
        matches = [e for e in entries if e["record"]["run_id"] == run_id]
        if len(matches) > 1:
            raise RuntimeError("ambiguous terminal evidence")
        return matches[0] if matches else None

    def _anchored(self, pipeline_id: str) -> tuple[list[dict], dict | None]:
        """Split the chain into the records up to the durable head and one possible record after it. The database
        announced the hash of that record before the object was written, so a crash between the object and the head
        leaves exactly this record. All other differences are an error."""
        entries = chains(self.plat, pipeline_id).get(pipeline_id, [])
        store = PositionStore(self.plat.position_dsn)
        head = store.evidence_heads().get(pipeline_id)
        if _matches_head(pipeline_id, entries, head):
            return entries, None
        if (entries and _chain_valid(pipeline_id, entries) and _matches_head(pipeline_id, entries[:-1], head)
                and store.announced_evidence(pipeline_id) == (entries[-1]["sequence"], entries[-1]["record_hash"])):
            return entries[:-1], entries[-1]
        raise RuntimeError("evidence chain differs from durable head; reconciliation required")

    def _settle(self, pipeline_id: str) -> list[dict]:
        """Complete the anchor of an announced record. The caller holds the pipeline lock."""
        entries, tail = self._anchored(pipeline_id)
        store = PositionStore(self.plat.position_dsn)
        if tail is None and (pending := store.outbox(pipeline_id)):
            if (not _chain_valid(pipeline_id, [*entries, pending])
                    or store.announced_evidence(pipeline_id) != (len(entries), pending["record_hash"])):
                raise RuntimeError("invalid evidence outbox")
            self.plat.evidence.create(f"records/{pipeline_id}/{len(entries):010d}.json",
                                      json.dumps(pending).encode())
            tail = pending
        if tail is not None:
            head = (entries[-1]["sequence"], entries[-1]["record_hash"]) if entries else None
            PositionStore(self.plat.position_dsn).advance_evidence_head(pipeline_id, head, tail["record_hash"])
            entries = [*entries, tail]
        return entries

    def complete_without_data(self, run_id: str, pipeline_id: str) -> None:
        """OpenLineage needs an end event for each START, also when the source has nothing new."""
        self._emit(RunEvent(eventType=RunState.COMPLETE, eventTime=utcnow(), run=Run(runId=run_id),
                            job=Job(namespace=self.plat.namespace, name=pipeline_id), producer=PRODUCER))

    def verify_empty_complete(self, run_id: str, pipeline_id: str) -> bool:
        try:
            event = json.loads(self.plat.evidence.get(f"openlineage/{pipeline_id}/{run_id}/COMPLETE.json"))
            return (event["eventType"] == "COMPLETE" and event["run"]["runId"] == run_id
                    and event["job"]["name"] == pipeline_id and event["job"]["namespace"] == self.plat.namespace
                    and not event.get("outputs"))
        except (OSError, ValueError, KeyError, TypeError, NotFoundError):
            return False

    def terminal_time(self, run_id: str, pipeline_id: str) -> str:
        event = json.loads(self.plat.evidence.get(f"openlineage/{pipeline_id}/{run_id}/COMPLETE.json"))
        return event["eventTime"]

    def record_once(self, rec: dict) -> str:
        """Recover an exact terminal record from a prepared intent, never an arbitrary orphan."""
        expected = json.loads(json.dumps(rec, default=str))
        matches = [e for e in self._settle(rec["pipeline_id"]) if e["record"]["run_id"] == rec["run_id"]]
        if not matches:
            return self.record(rec)
        if len(matches) != 1 or matches[0]["record"] != expected:
            raise ValueError("terminal run record differs from prepared release")
        return matches[0]["record_hash"]

    def fail(self, run_id: str, pipeline_id: str, message: str) -> None:
        ev = RunEvent(eventType=RunState.FAIL, eventTime=utcnow(),
                      run=Run(runId=run_id, facets={"errorMessage": error_message_run.ErrorMessageRunFacet(
                          message=message, programmingLanguage="python")}),
                      job=Job(namespace=self.plat.namespace, name=pipeline_id), producer=PRODUCER)
        self._emit(ev)

    def record(self, run_record: dict) -> str:
        """Add the run record to the hash chain of its pipeline: records/<pipeline>/<sequence>.json.

        Each record holds the hash of the record before it, so a changed record breaks the chain. Each
        object is written once (conditional create). Two writers cannot both take the same sequence number."""
        pipeline = run_record["pipeline_id"]
        entries = self._settle(pipeline)
        previous = (entries[-1]["sequence"], entries[-1]["record_hash"]) if entries else None
        entry = _entry(run_record, len(entries), previous[1] if previous else "0" * 64)
        store = PositionStore(self.plat.position_dsn)
        store.announce_evidence(pipeline, entry)
        self.plat.evidence.create(f"records/{pipeline}/{entry['sequence']:010d}.json",
                                  json.dumps(entry, default=str).encode())
        # After a crash here, the next run anchors this exact record (_settle).
        store.advance_evidence_head(pipeline, previous, entry["record_hash"])
        return entry["record_hash"]


def _entry(run_record: dict, sequence: int, prev: str) -> dict:
    body = json.dumps(run_record, sort_keys=True, default=str)
    return {"sequence": sequence, "prev_hash": prev, "record_hash": hashlib.sha256((prev + body).encode()).hexdigest(),
            "record": run_record}


def _ns(uri: str) -> str:
    scheme, rest = uri.split("://", 1)
    return f"{scheme}://{rest.split('/', 1)[0]}" if scheme != "file" else "file"


def _name(uri: str) -> str:
    scheme, rest = uri.split("://", 1)
    return "/" + rest.split("/", 1)[1] if scheme != "file" else rest


def chains(plat: Platform, pipeline_id: str | None = None) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {}
    prefix = f"records/{pipeline_id}/" if pipeline_id else "records/"
    for key in plat.evidence.list(prefix):
        out.setdefault(key.split("/")[1], []).append(json.loads(plat.evidence.get(key)))
    return out


def _chain_valid(pipeline: str, entries: list[dict]) -> bool:
    prev = "0" * 64
    try:
        for i, e in enumerate(entries):
            body = json.dumps(e["record"], sort_keys=True, default=str)
            digest = hashlib.sha256((prev + body).encode()).hexdigest()
            if (e["sequence"] != i or e["prev_hash"] != prev or digest != e["record_hash"]
                    or e["record"]["pipeline_id"] != pipeline):
                return False
            prev = digest
    except (KeyError, TypeError, ValueError):
        return False
    return True


def _matches_head(pipeline: str, entries: list[dict], head: tuple[int, str] | None) -> bool:
    if head is None:
        return not entries
    return bool(entries) and _chain_valid(pipeline, entries) and (
        entries[-1]["sequence"], entries[-1]["record_hash"]) == head


CHECK_SECONDS = 60.0


class CheckBusy(Exception):
    """No integrity verdict was possible within the verification budget."""


@contextmanager
def _locked_chain(plat: Platform, store: PositionStore, pipeline: str,
                  deadline: float) -> Iterator[tuple[list[dict], bool]]:
    # Use the runner's key. The lock connection holds no table locks while the
    # consumer opens other ledger connections to validate the trusted receipt.
    with psycopg.connect(plat.position_dsn) as lock:
        remaining = int((deadline - time.monotonic()) * 1000)
        if remaining <= 0:
            raise CheckBusy(pipeline)
        lock.execute("select set_config('lock_timeout', %s, true)", (f"{remaining}ms",))
        try:
            lock.execute("select pg_advisory_xact_lock(%s)", (advisory_lock_key(pipeline),))
        except psycopg.errors.LockNotAvailable as exc:
            raise CheckBusy(pipeline) from exc
        lock.execute("set local lock_timeout to default")
        head = store.evidence_heads().get(pipeline)
        entries = chains(plat, pipeline).get(pipeline, [])
        yield entries, head is not None and _matches_head(pipeline, entries, head)
        # Fail closed if the lock session disappeared during the check.
        lock.execute("select 1")
        if time.monotonic() >= deadline:
            raise CheckBusy(pipeline)


@contextmanager
def database_checks(plat: Platform, deadline: float, target: str | None = None
                    ) -> Iterator[tuple[list[dict], dict[str, bool]]]:
    """Discover IDs only. Re-read each anchor and its records under one lock at a time."""
    store = PositionStore(plat.position_dsn)
    inventory = set(store.evidence_heads()) | {k.split("/")[1] for k in plat.evidence.list("records/")}
    results = {}
    for pipeline in sorted(inventory):
        if pipeline != target:
            with _locked_chain(plat, store, pipeline, deadline) as (_, ok):
                results[pipeline] = ok
    if target is None:
        yield [], results
    else:
        with _locked_chain(plat, store, target, deadline) as (entries, ok):
            results[target] = ok
            yield entries, results


def verify_chain(plat: Platform) -> dict[str, bool]:
    """Structural check only. Cannot prove that the tail or an entire chain survived."""
    return {p: _chain_valid(p, e) for p, e in chains(plat).items()}


def verify_anchored_chain(plat: Platform, anchors: dict[str, tuple[int, str]]) -> dict[str, bool]:
    """Verify content and completeness against a separately protected expected inventory."""
    observed = chains(plat)
    return {p: p in anchors and _matches_head(p, observed.get(p, []), anchors[p])
            for p in observed.keys() | anchors.keys()}


def signed_checkpoint_heads(document: dict, public_key: bytes,
                            expected_checkpoint_id: str) -> dict[str, tuple[int, str]]:
    """Verify the external auditor's inventory; the expected checkpoint ID must come from that auditor.

    A caller reading the checkpoint and trust key from the same mutable evidence store has not
    established an independent audit boundary.
    """
    import base64
    import re

    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
    from cryptography.hazmat.primitives.serialization import load_pem_public_key

    try:
        claims = document["claims"]
        key = load_pem_public_key(public_key)
        if not isinstance(key, Ed25519PublicKey):
            raise ValueError("unsupported audit trust key")
        payload = json.dumps(claims, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                             allow_nan=False).encode()
        key.verify(base64.b64decode(document["signature"], validate=True), payload)
        if not expected_checkpoint_id or claims["checkpoint_id"] != expected_checkpoint_id:
            raise ValueError("checkpoint is not the independently expected checkpoint")
        heads = claims["heads"]
        if not isinstance(heads, dict) or not heads:
            raise ValueError("empty expected audit inventory")
        result = {}
        for pipeline, head in heads.items():
            seq, digest = head["sequence"], head["record_hash"]
            if (not isinstance(pipeline, str) or not pipeline or type(seq) is not int or seq < 0
                    or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)):
                raise ValueError("malformed audit inventory")
            result[pipeline] = (seq, digest)
        return result
    except (InvalidSignature, KeyError, TypeError, AttributeError) as exc:
        raise ValueError("invalid independent checkpoint") from exc
