"""Deploy contracts that the live GCP test showed, and that a cluster is not needed to prove."""
from __future__ import annotations

import json
import re
from pathlib import Path

from conftest import REPO

GCP_TF = (REPO / "deploy/terraform/gcp/main.tf").read_text()
APPROVED_REGIONS = ["local", "europe-west2", "uksouth", "eu-west-2"]


def test_gcp_workload_identity_waits_for_the_cluster():
    wi = re.search(
        r'resource "google_service_account_iam_member" "wi" \{.*?\n\}',
        GCP_TF,
        re.S,
    )
    assert wi, "GCP Terraform must keep one Workload Identity binding resource"
    assert "google_container_cluster.this" in wi.group(0)
    assert "svc.id.goog" in GCP_TF
    members = re.findall(r'resource "google_service_account_iam_member"', GCP_TF)
    assert len(members) == 1


def test_gcp_node_disks_are_explicit_and_keep_regional_placement():
    cluster = re.search(r'resource "google_container_cluster" "this" \{.*?\n\}', GCP_TF, re.S)
    pool = re.search(r'resource "google_container_node_pool" "default" \{.*?\n\}', GCP_TF, re.S)
    assert cluster and pool
    for block in (cluster.group(0), pool.group(0)):
        assert 'disk_type' in block and "pd-standard" in block
        assert "disk_size_gb" in block
    assert "node_locations" not in pool.group(0)
    assert 'machine_type = "e2-standard-4"' in pool.group(0)
    assert 'default = "europe-west2"' in GCP_TF
    assert "us-central1" not in GCP_TF


def test_cloud_overlays_define_the_partner_warehouse():
    for env, storage in (("local", "s3"), ("gcp", "gcs"), ("aws", "s3"), ("azure", "adls")):
        folder = REPO / "deploy/platform/overlays" / env / "warehouses"
        names = {json.loads(p.read_text())["warehouse-name"] for p in folder.glob("*.json")}
        assert names == {"govingest", "partner"}, env
        partner = json.loads((folder / "partner.json").read_text())
        govingest = json.loads((folder / "govingest.json").read_text())
        assert partner["storage-profile"]["type"] == storage
        assert partner["storage-profile"]["key-prefix"] == "partner"
        assert govingest["storage-profile"]["key-prefix"] == "govingest"
        if env != "local":
            assert partner["storage-credential"] == govingest["storage-credential"]
            assert partner["storage-profile"]["bucket" if env != "azure" else "filesystem"] == (
                govingest["storage-profile"]["bucket" if env != "azure" else "filesystem"]
            )


def test_report_pod_uses_the_runner_identity():
    script = (REPO / "deploy/e2e.sh").read_text()
    assert "kubectl" in script and "run" in script
    assert "serviceAccountName" in script
    assert "govingest-runner" in script
    assert script.count("kubectl -n \"$NS\" run") == 1


def test_dags_stay_paused_until_sources_are_ready():
    values = (REPO / "deploy/helm/airflow-values.yaml").read_text()
    deploy = (REPO / "deploy/app/deploy.sh").read_text()
    e2e = (REPO / "deploy/e2e.sh").read_text()
    assert 'AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION, value: "True"' in values
    assert 'DAGS_ARE_PAUSED_AT_CREATION\\",\\"value\\":\\"True\\"' in deploy or (
        'DAGS_ARE_PAUSED_AT_CREATION","value":"True"' in deploy
    )
    assert "dags unpause" not in deploy
    assert "GOVINGEST_HOLD_DAGS" not in deploy
    assert "GOVINGEST_HOLD_DAGS" not in e2e
    seed_at = e2e.index("demo-seed-partner")
    warehouse_at = e2e.index("/management/v1/warehouse")
    partner_at = e2e.index('"name":"partner"')
    unpause_at = e2e.index("dags unpause")
    assert seed_at < warehouse_at < partner_at < unpause_at


def test_airflow_uses_the_release_that_skips_configmap_volume_internals():
    values = (REPO / "deploy/helm/airflow-values.yaml").read_text()
    install = (REPO / "deploy/platform/install.sh").read_text()
    assert 'defaultAirflowTag: "3.4.1"' in values
    assert 'airflowVersion: "3.4.1"' in values
    assert "AIRFLOW=1.22.0" in install
    assert "govingest-dags" in values and "optional: true" in values


def test_t7_approved_regions_stay_unchanged():
    platform = json.loads((REPO / "policies/data/platform/data.json").read_text())
    assert platform["allowed_regions"] == APPROVED_REGIONS
    assert "us-central1" not in platform["allowed_regions"]
    for spec in (REPO / "products").glob("*/*/*.pipeline.yaml"):
        text = spec.read_text()
        assert "us-central1" not in text
        assert "europe-west2" in text
