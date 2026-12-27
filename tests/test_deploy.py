"""Deploy contracts that the live GCP test showed, and that a cluster is not needed to prove."""
from __future__ import annotations

import json
import re

import yaml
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
    values = (REPO / "deploy/helm/airflow-values.yaml").read_text()
    doc = yaml.safe_load(values)
    assert doc["workers"]["celery"]["persistence"]["size"] == "10Gi"
    assert doc["triggerer"]["persistence"]["size"] == "10Gi"
    workers = doc.get("workers", {})
    assert "workers" not in doc or "persistence" not in workers or "size" not in workers.get("persistence", {})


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


def test_oms_db_managed_role_uses_password_secret():
    docs = list(yaml.safe_load_all((REPO / "deploy/demo/sources.yaml").read_text()))
    cluster = next(doc for doc in docs if doc and doc.get("kind") == "Cluster" and doc["metadata"]["name"] == "oms-db")
    replication = next(r for r in cluster["spec"]["managed"]["roles"] if r["name"] == "govingest_replication")
    # CloudNativePG reserves <cluster>-replication for the TLS certificate of streaming_replica.
    assert replication["passwordSecret"] == {"name": "pg-oms-replication"}
    text = (REPO / "deploy/demo/sources.yaml").read_text()
    for token in ("gcp", "aws", "azure", "gke", "eks", "aks", "SecretStore", "ExternalSecret"):
        assert token not in text
    platform = (REPO / "deploy/platform/base/postgres.yaml").read_text()
    assert "passwordSecret: {name: pg-lakekeeper}" in platform
    assert "passwordSecret: {name: pg-airflow}" in platform


def test_e2e_fills_the_secrets_before_the_sources_and_does_not_read_oms_db_app():
    script = (REPO / "deploy/e2e.sh").read_text()
    helper = (REPO / "deploy/demo/wait-oms-db-role.sh").read_text()
    order = ["create secret generic pg-oms-replication", "deploy/demo |", "wait cluster.postgresql.cnpg.io/oms-db",
             "deploy/demo/wait-oms-db-role.sh", "rollout restart deploy/connect", "deploy/app/deploy.sh"]
    assert [script.index(text) for text in order] == sorted(script.index(text) for text in order)
    assert "kubernetes.io/basic-auth" in script and "cnpg.io/reload" in script
    assert "get secret oms-db-app" not in script + helper
    assert "managedRolesStatus.byStatus.reconciled" in helper and "cannotReconcile" in helper


def test_simulators_take_their_passwords_from_the_same_secret_as_the_pipelines():
    docs = [d for d in yaml.safe_load_all((REPO / "deploy/demo/sources.yaml").read_text()) if d]
    env = {}
    for doc in docs:
        if doc["kind"] == "Deployment":
            for e in doc["spec"]["template"]["spec"]["containers"][0].get("env", []):
                env[e["name"]] = e["valueFrom"]["secretKeyRef"]
    assert env == {"SIM_SFTP_PASSWORD": {"name": "govingest-secrets", "key": "prod.suppliers.sftp"},
                   "SIM_CRM_CLIENT_SECRET": {"name": "govingest-secrets", "key": "prod.crm.api-client"}}
    script = (REPO / "deploy/e2e.sh").read_text()
    assert "sftp-test-password" not in script and "local-dev-secret" not in script


def test_e2e_puts_a_value_in_each_cloud_secret():
    refs = json.loads((REPO / "build/secret-refs.json").read_text())["secret_refs"]
    script = (REPO / "deploy/e2e.sh").read_text()
    assert [r for r in refs if not re.search(rf"put {re.escape(r.replace('/', '.'))}( <|$)", script, re.M)] == []


def test_e2e_uses_the_given_images_in_each_place():
    script = (REPO / "deploy/e2e.sh").read_text()
    after_setup = script[script.index('step "1 images"'):]
    assert "govingest-test:e2e" not in after_setup.replace("s|govingest-test:e2e|", "")
    assert "govingest:e2e" not in after_setup


def test_demo_cloud_overlays_sync_oms_replication_secret():
    shared = yaml.safe_load((REPO / "deploy/demo/replication-secret/externalsecret.yaml").read_text())
    assert shared["spec"]["secretStoreRef"] == {"kind": "SecretStore", "name": "govingest"}
    target = shared["spec"]["target"]
    assert target["name"] == "pg-oms-replication"
    assert target["template"]["type"] == "kubernetes.io/basic-auth"
    assert target["template"]["metadata"]["labels"]["cnpg.io/reload"] == "true"
    assert target["template"]["data"]["username"] == "govingest_replication"
    assert shared["spec"]["data"][0]["remoteRef"] == {"key": "govingest-prod-oms-replication", "version": "latest"}
    for cloud in ("gcp", "aws", "azure"):
        assert "../../replication-secret" in (REPO / "deploy/demo/overlays" / cloud / "kustomization.yaml").read_text()
        store = (REPO / "deploy/app/overlays" / cloud / "external-secrets.yaml").read_text()
        assert "kind: SecretStore" in store and "name: govingest" in store


def test_deploy_replaces_the_registration_job_and_waits_for_it():
    script = (REPO / "deploy/app/deploy.sh").read_text()
    delete_at = script.index("delete job -l app.kubernetes.io/name=register-connectors")
    apply_at = script.index("kubectl apply --server-side")
    wait_at = script.index("wait job -l app.kubernetes.io/name=register-connectors --for=condition=Complete")
    assert delete_at < apply_at < wait_at
    job = yaml.safe_load((REPO / "build/k8s/register-connectors.yaml").read_text())
    assert job["metadata"]["labels"]["app.kubernetes.io/name"] == "register-connectors"
    assert "--fail-with-body" in job["spec"]["template"]["spec"]["containers"][0]["command"][2]


def test_gcp_live_test_settings_are_off_by_default():
    variable = GCP_TF[GCP_TF.index('variable "live_test"'):]
    assert "default     = false" in variable[:variable.index("\n}")]
    assert "deletion_protection      = !var.live_test" in GCP_TF
    assert "allow_external_traffic = var.live_test" in GCP_TF
    assert GCP_TF.count("force_destroy               = var.live_test") == 2
    assert "count         = var.live_test ? 1 : 0" in _tf_block("google_artifact_registry_repository", "test")


def test_kustomizations_stay_inside_their_folder():
    """The default Kustomize build refuses a file outside the folder of the kustomization. A folder is permitted."""
    outside = []
    for path in [*(REPO / "deploy").rglob("kustomization.yaml")]:
        for resource in yaml.safe_load(path.read_text()).get("resources", []):
            if resource.startswith("..") and resource.endswith((".yaml", ".yml")):
                outside.append(f"{path.relative_to(REPO)}: {resource}")
    assert outside == []


def test_landing_retention_is_the_same_in_the_policy_and_in_each_cloud():
    days = json.loads((REPO / "policies/data/platform/data.json").read_text())["landing_retention_days"]
    for cloud in ("gcp", "aws", "azure"):
        text = (REPO / f"deploy/terraform/{cloud}/main.tf").read_text()
        variable = re.search(r'variable "landing_retention_days" \{.*?\n\}', text, re.S)
        assert variable and f"default = {days}" in re.sub(r" +", " ", variable.group(0)), cloud


def test_erased_data_has_an_end_date_in_gcp_and_aws():
    assert 'each.key == "landing"' in _tf_block("google_storage_bucket", "locked")
    assert "days_since_noncurrent_time = 7" in _tf_block("google_storage_bucket", "open")
    aws = (REPO / "deploy/terraform/aws/main.tf").read_text()
    assert "expiration { days = var.landing_retention_days }" in aws


def test_gcp_private_nodes_have_a_dedicated_network_with_nat_for_one_subnet():
    assert "auto_create_subnetworks = false" in _tf_block("google_compute_network", "this")
    subnet, nat = _tf_block("google_compute_subnetwork", "this"), _tf_block("google_compute_router_nat", "this")
    assert "private_ip_google_access = true" in subnet
    assert 'source_subnetwork_ip_ranges_to_nat = "LIST_OF_SUBNETWORKS"' in nat
    assert "google_compute_subnetwork.this.id" in nat
    cluster = _tf_block("google_container_cluster", "this")
    assert "google_compute_network.this.id" in cluster and "google_compute_subnetwork.this.id" in cluster
    assert "google_compute_router_nat.this" in _tf_block("google_container_node_pool", "default")   # images need NAT


def test_gcp_terraform_has_remote_state_and_a_locked_provider():
    folder = REPO / "deploy/terraform/gcp"
    assert 'backend "gcs"' in (folder / "backend.tf").read_text()
    wanted = re.search(r'source = "hashicorp/google", version = "~> (\d+\.\d+)\.0"', GCP_TF)
    assert wanted, "pin the provider to one minor version"
    lock = (folder / ".terraform.lock.hcl").read_text()
    assert re.search(rf'version     = "{re.escape(wanted[1])}\.\d+"', lock)
