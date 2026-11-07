"""GV1 Evidence Recorder: OpenLineage run events plus a hash-chained evidence record (T6, D19)."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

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
from openlineage.client.transport.file import FileConfig, FileTransport

from .contract import Contract
from .workspace import Workspace, utcnow

PRODUCER = "https://example.org/govingest/1.0.0"
NAMESPACE = os.environ.get("GOVINGEST_NAMESPACE", "ingest.local")


@attr.define
class TrustCriteriaRunFacet(RunFacet):
    """Custom run facet of this document: one result for each trust criterion T1 to T8."""
    criteria: dict = attr.field(factory=dict)
    policy_decision_id: str | None = attr.field(default=None)

    @staticmethod
    def _get_schema() -> str:
        return "https://example.org/govingest/facets/TrustCriteriaRunFacet.json"


class Recorder:
    def __init__(self, ws: Workspace):
        self.ws = ws
        self.events_path = ws.evidence / "openlineage.jsonl"
        transport = FileTransport(FileConfig(log_file_path=str(self.events_path), append=True))
        self.client = OpenLineageClient(transport=transport)
        self.extra = []
        if url := os.environ.get("OPENLINEAGE_URL"):          # OpenMetadata or Marquez lineage API
            from openlineage.client.transport.http import HttpConfig, HttpTransport
            self.extra.append(OpenLineageClient(transport=HttpTransport(HttpConfig(url=url))))

    def _emit(self, ev: RunEvent) -> None:
        self.client.emit(ev)
        for c in self.extra:
            c.emit(ev)

    def start(self, run_id: str, pipeline_id: str, owner: str) -> None:
        job = Job(namespace=NAMESPACE, name=pipeline_id,
                  facets={"ownership": ownership_job.OwnershipJobFacet(owners=[ownership_job.Owner(name=owner, type="DATA_OWNER")])})
        self._emit(RunEvent(eventType=RunState.START, eventTime=utcnow(), run=Run(runId=run_id), job=job, producer=PRODUCER))

    def complete(self, run_id: str, pipeline_id: str, contract: Contract, landing_prefix: str, table: str,
                 assertions: list[dict], rows_written: int, criteria: dict, decision_id: str | None) -> dict:
        inputs = [InputDataset(namespace="file", name=landing_prefix, inputFacets={
            "dataQualityAssertions": data_quality_assertions_dataset.DataQualityAssertionsDatasetFacet(assertions=[
                data_quality_assertions_dataset.Assertion(assertion=a["assertion"], success=bool(a["success"]),
                                                          column=a.get("column"), actual=a.get("actual"))
                for a in assertions])})]
        outputs = [OutputDataset(namespace="iceberg://govingest", name=table, facets={
            "schema": schema_dataset.SchemaDatasetFacet(fields=[
                schema_dataset.SchemaDatasetFacetFields(name=f.name, type=f.physical_type or f.logical_type)
                for f in contract.trusted_fields()])},
            outputFacets={"outputStatistics": output_statistics_output_dataset.OutputStatisticsOutputDatasetFacet(rowCount=rows_written)})]
        ev = RunEvent(eventType=RunState.COMPLETE, eventTime=utcnow(),
                      run=Run(runId=run_id, facets={"trustCriteria": TrustCriteriaRunFacet(criteria=criteria, policy_decision_id=decision_id)}),
                      job=Job(namespace=NAMESPACE, name=pipeline_id), inputs=inputs, outputs=outputs, producer=PRODUCER)
        self._emit(ev)
        return {"eventType": "COMPLETE", "runId": run_id}

    def fail(self, run_id: str, pipeline_id: str, message: str) -> None:
        ev = RunEvent(eventType=RunState.FAIL, eventTime=utcnow(),
                      run=Run(runId=run_id, facets={"errorMessage": error_message_run.ErrorMessageRunFacet(
                          message=message, programmingLanguage="python")}),
                      job=Job(namespace=NAMESPACE, name=pipeline_id), producer=PRODUCER)
        self._emit(ev)

    def record(self, run_record: dict) -> str:
        """Append the run record to a hash chain. A changed record breaks the chain (tamper evidence)."""
        chain = self.ws.evidence / "records.jsonl"
        prev = "0" * 64
        if chain.exists() and chain.stat().st_size:
            prev = json.loads(chain.read_text().splitlines()[-1])["record_hash"]
        body = json.dumps(run_record, sort_keys=True, default=str)
        rec_hash = hashlib.sha256((prev + body).encode()).hexdigest()
        with chain.open("a") as fh:
            fh.write(json.dumps({"prev_hash": prev, "record_hash": rec_hash, "record": run_record}, default=str) + "\n")
        return rec_hash


def verify_chain(path: Path) -> bool:
    prev = "0" * 64
    for line in path.read_text().splitlines():
        e = json.loads(line)
        body = json.dumps(e["record"], sort_keys=True, default=str)
        if e["prev_hash"] != prev or hashlib.sha256((prev + body).encode()).hexdigest() != e["record_hash"]:
            return False
        prev = e["record_hash"]
    return True
