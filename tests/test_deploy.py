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
    """Verify that all govingest runner pods use the runner identity.

    The e2e.sh script runs multiple pods:
    - report() helper: for govingest commands (needs runner identity)
    - reject-send: for sending invalid webhooks (test image, no runner identity)
    - reject-run: for running pipeline in reject test (needs runner identity)
    """
    script = (REPO / "deploy/e2e.sh").read_text()
    assert "kubectl" in script and "run" in script
    assert "serviceAccountName" in script
    assert "govingest-runner" in script
    assert script.count('"serviceAccountName":"govingest-runner"') >= 2, \
        "at least two pod specs (report helper and reject-run) must use govingest-runner identity"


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


def _tf_block(kind: str, name: str) -> str:
    match = re.search(rf'resource "{kind}" "{name}" \{{.*?\n\}}', GCP_TF, re.S)
    assert match, f"GCP Terraform must keep {kind}.{name}"
    return match.group(0)


def test_gcp_cost_labels_on_cluster_and_buckets():
    cluster = _tf_block("google_container_cluster", "this")
    locked = _tf_block("google_storage_bucket", "locked")
    opened = _tf_block("google_storage_bucket", "open")
    assert "default_labels" in GCP_TF
    for key in ("app", "environment", "test-run"):
        assert key in GCP_TF
    assert "resource_labels" in cluster
    assert "labels" in locked
    assert "labels" in opened
    assert 'variable "environment"' in GCP_TF
    assert 'variable "test_run"' in GCP_TF


def test_gcp_temporary_bucket_soft_delete_is_configurable():
    locked = _tf_block("google_storage_bucket", "locked")
    opened = _tf_block("google_storage_bucket", "open")
    assert 'variable "temporary_bucket_soft_delete_seconds"' in GCP_TF
    assert "soft_delete_policy" in opened
    assert "soft_delete_policy" not in locked


def test_gcp_security_settings_stay_unchanged():
    assert "deletion_protection      = true" in GCP_TF
    assert 'variable "lock_retention"' in GCP_TF
    assert "is_locked        = var.lock_retention" in GCP_TF
    assert "uniform_bucket_level_access = true" in GCP_TF
    assert 'public_access_prevention    = "enforced"' in GCP_TF
    assert "enable_private_nodes    = true" in GCP_TF
    assert "default = 30" in GCP_TF
    assert "default = 2555" in GCP_TF
    assert "default     = false" in GCP_TF


def test_t7_approved_regions_stay_unchanged():
    platform = json.loads((REPO / "policies/data/platform/data.json").read_text())
    assert platform["allowed_regions"] == APPROVED_REGIONS
    assert "us-central1" not in platform["allowed_regions"]
    for spec in (REPO / "products").glob("*/*/*.pipeline.yaml"):
        text = spec.read_text()
        assert "us-central1" not in text
        assert "europe-west2" in text


def test_airflow_log_pvc_sizes():
    import yaml

    values = (REPO / "deploy/helm/airflow-values.yaml").read_text()
    doc = yaml.safe_load(values)
    assert doc["workers"]["celery"]["persistence"]["size"] == "10Gi"
    assert doc["triggerer"]["persistence"]["size"] == "10Gi"
    assert "workers" not in doc or "persistence" not in doc.get("workers", {}) or "size" not in doc["workers"].get("persistence", {})


def test_helm_commands_have_explicit_timeout():
    install = (REPO / "deploy/platform/install.sh").read_text()
    for line in install.splitlines():
        if "helm upgrade --install" in line and "--wait" in line:
            assert "--timeout" in line, f"Helm command missing --timeout: {line.strip()}"


def test_airflow_helm_failure_prints_pvc_diagnostics():
    install = (REPO / "deploy/platform/install.sh").read_text()
    assert "kubectl -n \"$NS\" get pvc" in install
    assert "kubectl -n \"$NS\" get events --field-selector involvedObject.kind=PersistentVolumeClaim" in install


def test_env_file_outputs_end_with_newline():
    for cloud in ("gcp", "aws", "azure"):
        tf = (REPO / f"deploy/terraform/{cloud}/main.tf").read_text()
        assert r'])}' in tf and r'\n"' in tf, f"{cloud} env_file output must end with newline"
