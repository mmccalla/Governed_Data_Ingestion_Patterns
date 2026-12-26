"""GV1 Evidence Recorder: OpenLineage run events plus a hash-chained evidence record (T6, D19)."""
from __future__ import annotations

import hashlib
import json
import os
import sys

import attr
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
from .platform import AlreadyExists, Platform, Store, utcnow

PRODUCER = "https://example.org/govingest/1.0.0"


@attr.define
class TrustCriteriaRunFacet(RunFacet):
    """Custom run facet of this document: one result for each trust criterion T1 to T8."""
    criteria: dict = attr.field(factory=dict)
    policy_decision_id: str | None = attr.field(default=None)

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

    def complete(self, run_id: str, pipeline_id: str, contract: Contract, landing_prefix: str, table: str,
                 assertions: list[dict], rows_written: int, criteria: dict, decision_id: str | None,
                 post_publish_error: str | None = None) -> dict:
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
            "trustCriteria": TrustCriteriaRunFacet(criteria=criteria, policy_decision_id=decision_id)}
        if post_publish_error:
            facets["govingestPostPublishError"] = PostPublishErrorRunFacet(error=post_publish_error)
        ev = RunEvent(eventType=RunState.COMPLETE, eventTime=utcnow(),
                      run=Run(runId=run_id, facets=facets),
                      job=Job(namespace=self.plat.namespace, name=pipeline_id), inputs=inputs, outputs=outputs,
                      producer=PRODUCER)
        self._emit(ev)
        return {"eventType": "COMPLETE", "runId": run_id}

    def complete_without_data(self, run_id: str, pipeline_id: str) -> None:
        """OpenLineage needs an end event for each START, also when the source has nothing new."""
        self._emit(RunEvent(eventType=RunState.COMPLETE, eventTime=utcnow(), run=Run(runId=run_id),
                            job=Job(namespace=self.plat.namespace, name=pipeline_id), producer=PRODUCER))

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
        prefix = f"records/{run_record['pipeline_id']}/"
        for _ in range(10):
            keys = self.plat.evidence.list(prefix)
            seq, prev = 0, "0" * 64
            if keys:
                seq = int(keys[-1].rsplit("/", 1)[1].split(".")[0]) + 1
                prev = json.loads(self.plat.evidence.get(keys[-1]))["record_hash"]
            body = json.dumps(run_record, sort_keys=True, default=str)
            rec_hash = hashlib.sha256((prev + body).encode()).hexdigest()
            try:
                self.plat.evidence.create(f"{prefix}{seq:010d}.json", json.dumps(
                    {"sequence": seq, "prev_hash": prev, "record_hash": rec_hash, "record": run_record},
                        default=str).encode())
                return rec_hash
            except AlreadyExists:
                continue
        raise RuntimeError("evidence chain: too many concurrent writers")


def _ns(uri: str) -> str:
    scheme, rest = uri.split("://", 1)
    return f"{scheme}://{rest.split('/', 1)[0]}" if scheme != "file" else "file"


def _name(uri: str) -> str:
    scheme, rest = uri.split("://", 1)
    return "/" + rest.split("/", 1)[1] if scheme != "file" else rest


def chains(plat: Platform) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {}
    for key in plat.evidence.list("records/"):
        out.setdefault(key.split("/")[1], []).append(json.loads(plat.evidence.get(key)))
    return out


def verify_chain(plat: Platform) -> dict[str, bool]:
    """Check every pipeline chain. A record that was changed, removed or put in a different order fails."""
    result = {}
    for pipeline, entries in chains(plat).items():
        prev, ok = "0" * 64, True
        for i, e in enumerate(entries):
            body = json.dumps(e["record"], sort_keys=True, default=str)
            digest = hashlib.sha256((prev + body).encode()).hexdigest()
            if e["sequence"] != i or e["prev_hash"] != prev or digest != e["record_hash"]:
                ok = False
                break
            prev = e["record_hash"]
        result[pipeline] = ok
    return result
