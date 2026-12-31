"""D31: the deployment records the storage locations and each run reads the bucket locations again.
No test calls a cloud."""
import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest
from conftest import REPO

from govingest import residency
from govingest.platform import Platform
from govingest.spec import Pipeline

SPEC = REPO / "products/crm/crm-accounts/accounts.pipeline.yaml"
SCRIPT = REPO / "deploy/app/check-locations.py"
REGION = "europe-west2"
BUCKETS = {"landing": "gs://p-landing", "quarantine": "gs://p-work", "catalogue": "gs://p-work",
           "evidence": "gs://p-evidence", "warehouse": "gs://p-warehouse", "backups": "gs://p-backup"}


def _items() -> dict:
    return {name: {"id": BUCKETS.get(name, f"synthetic/{name}"), "region": REGION} for name in residency.ITEMS}


@pytest.fixture
def cloud(tmp_path, monkeypatch):
    for name, value in {
        "CRM_BASE_URL": "http://crm-api.govingest:8080", "GOVINGEST_WORKLOAD_IDENTITY": "runner@p",
        "GOVINGEST_LANDING_URL": "gs://p-landing", "GOVINGEST_EVIDENCE_URL": "gs://p-evidence",
        "PYICEBERG_CATALOG__GOVINGEST__URI": "http://lakekeeper.govingest:8181/catalog",
        "PYICEBERG_CATALOG__GOVINGEST__WAREHOUSE": "govingest"}.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(residency, "RECORD", tmp_path / "locations.json")
    plat = Platform("gs://p-work", "postgresql://u:x@platform-pg-rw.govingest:5432/govingest", tmp_path,
                    kafka={"bootstrap.servers": "platform-kafka-bootstrap.govingest:9092"},
                    opa_url="http://opa.govingest:8181", region=REGION)

    def write(items=None, region=REGION):
        residency.RECORD.write_text(json.dumps({"checked_at": "2026-12-31T18:00:00Z", "region": region,
                                                "items": _items() if items is None else items}))
    return Pipeline.load(SPEC), plat, write


def test_a_complete_record_admits_and_the_receipt_names_its_source(cloud):
    p, plat, write = cloud
    write()
    receipt = residency.require(p, plat)
    assert receipt["kind"] == "deployment-record" and receipt["checked_at"] and len(receipt["record_sha256"]) == 64


def test_an_absent_or_damaged_record_denies(cloud):
    p, plat, _ = cloud
    with pytest.raises(residency.ResidencyDenied):
        residency.require(p, plat)
    residency.RECORD.write_text("{")
    with pytest.raises(residency.ResidencyDenied):
        residency.require(p, plat)


@pytest.mark.parametrize("change", ["region", "missing", "extra", "no_id", "other_bucket", "record_region"])
def test_a_wrong_record_denies(cloud, change):
    p, plat, write = cloud
    items = _items()
    if change == "region":
        items["logs"]["region"] = "global"
    elif change == "missing":
        del items["backups"]
    elif change == "extra":
        items["other"] = {"id": "x", "region": REGION}
    elif change == "no_id":
        items["secrets"]["id"] = ""
    elif change == "other_bucket":
        items["landing"]["id"] = "gs://different"
    write(items, region="us-central1" if change == "record_region" else REGION)
    with pytest.raises(residency.ResidencyDenied):
        residency.require(p, plat)


@pytest.mark.parametrize("change", ["database", "hostaddr", "kafka"])
def test_a_service_outside_the_cluster_denies(cloud, change):
    """The record gives the disks of the services in the cluster, so an outside address has no known location."""
    p, plat, write = cloud
    write()
    if change == "database":
        plat.position_dsn = "postgresql://u:x@db.example.com/govingest"
    elif change == "hostaddr":
        plat.position_dsn += "?hostaddr=203.0.113.5"
    else:
        plat.kafka = {"bootstrap.servers": "platform-kafka-bootstrap.govingest:9092,broker.example.com:9092"}
    with pytest.raises(residency.ResidencyDenied):
        residency.require(p, plat)


def _provider(monkeypatch, locations):
    asked = []

    def location(bucket):
        asked.append(bucket)
        answer = locations.get(bucket, REGION)
        if isinstance(answer, Exception):
            raise answer
        return answer
    monkeypatch.setitem(residency.READERS, "gs", location)
    return asked


def test_a_run_reads_each_bucket_location_again(cloud, monkeypatch):
    p, plat, write = cloud
    write()
    asked = _provider(monkeypatch, {})
    receipt = residency.observe(p, plat)
    assert sorted(asked) == ["p-backup", "p-evidence", "p-landing", "p-warehouse", "p-work"]
    assert receipt["buckets"] == {f"gs://{b}": REGION for b in asked} and receipt["observed_at"]


@pytest.mark.parametrize("answer", ["us-central1", "eu", None, ConnectionError("no answer")])
def test_a_moved_bucket_or_no_answer_stops_the_run(cloud, monkeypatch, answer):
    p, plat, write = cloud
    write()
    _provider(monkeypatch, {"p-warehouse": answer})
    with pytest.raises(residency.ResidencyDenied):
        residency.observe(p, plat)


def test_a_provider_without_a_reader_denies(cloud, monkeypatch):
    p, plat, write = cloud
    items = _items()
    items["warehouse"]["id"] = "s3://p-warehouse"
    write(items)
    _provider(monkeypatch, {})
    with pytest.raises(residency.ResidencyDenied, match="no location reader"):
        residency.observe(p, plat)


def test_the_google_reader_uses_the_pod_identity_and_reads_only_the_location(monkeypatch):
    calls = []

    class Answer:
        def __init__(self, body): self.body = body
        def raise_for_status(self): pass
        def json(self): return self.body

    def get(url, headers=None, params=None, timeout=None):
        calls.append((url, headers, params, timeout))
        return Answer({"access_token": "t"} if "169.254" in url else {"location": "EUROPE-WEST2"})
    monkeypatch.setattr(residency.requests, "get", get)
    assert residency.READERS["gs"]("p-landing") == REGION
    (token_url, token_headers, _, _), (url, headers, params, timeout) = calls
    assert token_url.startswith("http://169.254.169.254/") and token_headers == {"Metadata-Flavor": "Google"}
    assert url == "https://storage.googleapis.com/storage/v1/b/p-landing" and params == {"fields": "location"}
    assert headers == {"Authorization": "Bearer t"} and timeout


def test_the_local_mode_reads_no_provider(plat):
    p = Pipeline.load(SPEC)
    assert residency.observe(p, plat)["kind"] == "synthetic-local"


# The deployment check: fake gcloud and kubectl give the answers.

SECRETS = [{"name": "projects/1/secrets/govingest-a",
            "replication": {"userManaged": {"replicas": [{"location": REGION}]}}}]


def _volumes(kafka=f"projects/p/zones/{REGION}-a/disks/k", database=f"projects/p/zones/{REGION}-b/disks/d"):
    return {"items": [{"spec": {"claimRef": {"namespace": "govingest", "name": "data-0-platform-dual-role-0"},
                                "csi": {"volumeHandle": kafka}}},
                      {"spec": {"claimRef": {"namespace": "govingest", "name": "platform-pg-1"},
                                "csi": {"volumeHandle": database}}},
                      {"spec": {"claimRef": {"namespace": "other", "name": "platform-pg-1"},
                                "csi": {"volumeHandle": "projects/p/zones/us-east1-b/disks/not-ours"}}}]}


def _run(tmp_path: Path, **answers):
    bindir = tmp_path / "bin"
    bindir.mkdir()
    state = {"buckets": {}, "sink": f"logging.googleapis.com/projects/p/locations/{REGION}/buckets/govingest",
             "secrets": SECRETS, "volumes": _volumes(), "cluster": REGION, "fail": "", **answers}
    (tmp_path / "state.json").write_text(json.dumps(state))
    fake = f"""#!/usr/bin/env python3
import json, sys
s = json.load(open({str(tmp_path / 'state.json')!r}))
a = sys.argv[1:]; line = " ".join([sys.argv[0].rsplit("/", 1)[-1], *a])
open({str(tmp_path / 'log')!r}, "a").write(line + "\\n")
if s["fail"] and s["fail"] in line: sys.exit("no answer")
if "storage buckets describe" in line: print(s["buckets"].get(a[3], "EUROPE-WEST2"))
elif "logging sinks describe" in line: print(s["sink"])
elif "secrets list" in line: print(json.dumps(s["secrets"]))
elif "clusters describe" in line: print(s["cluster"])
elif "get pv" in line: print(json.dumps(s["volumes"]))
elif "create configmap" in line:
    p = next(x.split("=", 2)[2] for x in a if x.startswith("--from-file"))
    open({str(tmp_path / 'record.json')!r}, "w").write(open(p).read()); print("kind: ConfigMap")
elif "apply" in line: sys.stdin.read()
"""
    for name in ("gcloud", "kubectl"):
        (bindir / name).write_text(fake)
        (bindir / name).chmod((bindir / name).stat().st_mode | stat.S_IEXEC)
    env = {**os.environ, "PATH": f"{bindir}:{os.environ['PATH']}", "GCP_PROJECT": "p", "CLOUD_REGION": REGION,
           "CLUSTER_NAME": "govingest", "LANDING_BUCKET": "p-landing", "EVIDENCE_BUCKET": "p-evidence",
           "WORK_BUCKET": "p-work", "WAREHOUSE_BUCKET": "p-warehouse", "BACKUP_BUCKET": "p-backup"}
    done = subprocess.run([sys.executable, str(SCRIPT), "gcp"], env=env, capture_output=True, text=True, timeout=60)
    return done, (tmp_path / "log").read_text()


def test_the_deployment_check_writes_a_record_that_the_pipelines_accept(tmp_path, cloud):
    p, plat, _ = cloud
    done, _log = _run(tmp_path)
    assert done.returncode == 0, done.stderr
    record = json.loads((tmp_path / "record.json").read_text())
    assert set(record["items"]) == residency.ITEMS and {i["region"] for i in record["items"].values()} == {REGION}
    assert "not-ours" not in json.dumps(record)
    residency.RECORD.write_text(json.dumps(record))
    assert residency.require(p, plat)["kind"] == "deployment-record"


@pytest.mark.parametrize("answers,word", [
    ({"buckets": {"gs://p-warehouse": "US"}}, "warehouse"),
    ({"sink": "logging.googleapis.com/projects/p/locations/global/buckets/_Default"}, "logs"),
    ({"secrets": [{"name": "x", "replication": {"automatic": {}}}]}, "secrets"),
    ({"secrets": []}, "secrets"),
    ({"volumes": _volumes(kafka="projects/p/zones/us-central1-a/disks/k")}, "buffer"),
    ({"volumes": {"items": []}}, "buffer"),
    ({"cluster": "us-central1"}, "compute")])
def test_a_wrong_location_stops_the_deployment_and_removes_the_old_record(tmp_path, answers, word):
    done, log = _run(tmp_path, **answers)
    assert done.returncode == 1 and word in done.stderr
    assert "delete configmap govingest-locations" in log and "create configmap" not in log


def test_no_answer_stops_the_deployment_but_keeps_the_old_record(tmp_path):
    done, log = _run(tmp_path, fail="logging sinks describe")
    assert done.returncode != 0
    assert "delete configmap" not in log and "create configmap" not in log
