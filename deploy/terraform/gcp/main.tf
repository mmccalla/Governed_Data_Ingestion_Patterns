# GCP: GKE with Workload Identity, write-once buckets, Secret Manager. CI deploys from a runner inside the cluster (deploy/runners).
# terraform apply, then: terraform output -raw env_file > ../../env/gcp.env
terraform {
  required_version = ">= 1.9"
  required_providers {
    google = { source = "hashicorp/google", version = "~> 6.50.0" }
  }
}

variable "admin_cidrs" {
  type        = list(string)
  description = "Networks that may reach the cluster API and the storage and secret endpoints (operators and the CI runner)."
}
variable "project" {
  type = string
}
variable "region" {
  type    = string
  default = "europe-west2"
}
variable "name" {
  type    = string
  default = "govingest"
}
variable "landing_retention_days" {
  type    = number
  default = 30
} # D16: short landing retention
variable "evidence_retention_days" {
  type    = number
  default = 2555
} # R-7Y evidence
variable "lock_retention" {
  type        = bool
  default     = false
  description = "true locks the bucket retention policy. A locked policy cannot be removed or shortened."
}
variable "environment" {
  type        = string
  default     = "reference"
  description = "Cost label environment. Use live-test for a live test."
}
variable "test_run" {
  type        = string
  default     = "none"
  description = "Cost label test-run. Use a short ID for a live test, for example r20261220a."
}
variable "live_test" {
  type        = bool
  default     = false
  description = "true only for a live test that ends with a full teardown: the cluster and full buckets can be deleted, the operator uses the IAM-protected DNS endpoint and the project gets a temporary image registry."
}
variable "temporary_bucket_soft_delete_seconds" {
  type        = number
  default     = 604800
  description = "Soft-delete duration of the work and warehouse buckets, in seconds. 0 disables soft delete. The default keeps the Google 7-day value."
  validation {
    condition = (
      var.temporary_bucket_soft_delete_seconds == 0 ||
      (var.temporary_bucket_soft_delete_seconds >= 604800 && var.temporary_bucket_soft_delete_seconds <= 7776000)
    )
    error_message = "temporary_bucket_soft_delete_seconds must be 0, or from 604800 to 7776000."
  }
}

provider "google" {
  project = var.project
  region  = var.region
  default_labels = {
    app         = "govingest"
    environment = var.environment
    "test-run"  = var.test_run
  }
}

locals {
  # Written by govingest assemble from the pipeline specifications, so the list cannot drift from the code.
  secret_refs = jsondecode(file("${path.module}/../../../build/secret-refs.json")).secret_refs
  ns          = "govingest"
  wi_member   = "serviceAccount:${var.project}.svc.id.goog"
  buckets     = { landing = var.landing_retention_days, evidence = var.evidence_retention_days }
  ksa         = { runner = ["govingest-runner", "govingest-receiver"], lakekeeper = ["lakekeeper"], secrets = ["govingest-secrets-reader"], backup = ["platform-pg", "platform-pg-restore"] }
}

# A dedicated network. The nodes have no public address: Private Google Access gives them the Google APIs, and
# Cloud NAT gives them the public image registries and the data sources. NAT accepts no connection from outside.
resource "google_compute_network" "this" {
  name                    = var.name
  auto_create_subnetworks = false
}
resource "google_compute_subnetwork" "this" {
  name                     = var.name
  network                  = google_compute_network.this.id
  region                   = var.region
  ip_cidr_range            = "10.60.0.0/20"
  private_ip_google_access = true
  secondary_ip_range {
    range_name    = "pods"
    ip_cidr_range = "10.64.0.0/16"
  }
  secondary_ip_range {
    range_name    = "services"
    ip_cidr_range = "10.65.0.0/20"
  }
  log_config {
    aggregation_interval = "INTERVAL_10_MIN"
    flow_sampling        = 0.1
    metadata             = "INCLUDE_ALL_METADATA"
  }
}
resource "google_compute_router" "this" {
  name    = var.name
  network = google_compute_network.this.id
  region  = var.region
}
resource "google_compute_router_nat" "this" {
  name                               = var.name
  router                             = google_compute_router.this.name
  region                             = var.region
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "LIST_OF_SUBNETWORKS"
  subnetwork {
    name                    = google_compute_subnetwork.this.id
    source_ip_ranges_to_nat = ["ALL_IP_RANGES"]
  }
  log_config {
    enable = true
    filter = "ERRORS_ONLY"
  }
}

resource "google_container_cluster" "this" {
  name                     = var.name
  location                 = var.region
  remove_default_node_pool = true
  initial_node_count       = 1
  network                  = google_compute_network.this.id
  subnetwork               = google_compute_subnetwork.this.id
  deletion_protection      = !var.live_test
  workload_identity_config { workload_pool = "${var.project}.svc.id.goog" }
  release_channel { channel = "REGULAR" }
  private_cluster_config {
    enable_private_nodes    = true
    enable_private_endpoint = false
    master_ipv4_cidr_block  = "172.16.0.0/28"
  }
  # The DNS endpoint accepts only callers with the IAM permission container.clusters.connect. It needs no bastion.
  control_plane_endpoints_config {
    dns_endpoint_config {
      allow_external_traffic = var.live_test
    }
  }
  ip_allocation_policy {
    cluster_secondary_range_name  = "pods"
    services_secondary_range_name = "services"
  }
  datapath_provider = "ADVANCED_DATAPATH"
  master_authorized_networks_config {
    dynamic "cidr_blocks" {
      for_each = var.admin_cidrs
      content {
        cidr_block = cidr_blocks.value
      }
    }
  }
  resource_labels = {
    app         = "govingest"
    environment = var.environment
    "test-run"  = var.test_run
  }
  # The default GKE boot disk is pd-balanced and counts against SSD_TOTAL_GB. pd-standard does not.
  node_config {
    disk_type    = "pd-standard"
    disk_size_gb = 100
  }
}

resource "google_container_node_pool" "default" {
  name       = "default"
  cluster    = google_container_cluster.this.id
  node_count = 1
  depends_on = [google_compute_router_nat.this] # the nodes pull public images at their first start
  node_config {
    machine_type = "e2-standard-4"
    disk_type    = "pd-standard"
    disk_size_gb = 100
    workload_metadata_config { mode = "GKE_METADATA" }
    shielded_instance_config { enable_secure_boot = true }
    oauth_scopes = ["https://www.googleapis.com/auth/cloud-platform"]
  }
}

resource "google_storage_bucket" "locked" {
  for_each                    = local.buckets
  name                        = "${var.project}-${var.name}-${each.key}"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = var.live_test
  retention_policy {
    retention_period = each.value * 86400
    is_locked        = var.lock_retention
  }
  # Landing copies end with their retention period (D16). Evidence has no rule that deletes it.
  dynamic "lifecycle_rule" {
    for_each = each.key == "landing" ? [each.value] : []
    content {
      condition { age = lifecycle_rule.value }
      action { type = "Delete" }
    }
  }
  labels = {
    app         = "govingest"
    environment = var.environment
    "test-run"  = var.test_run
  }
}

resource "google_storage_bucket" "open" {
  for_each                    = toset(["work", "warehouse", "backup"])
  name                        = "${var.project}-${var.name}-${each.key}"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = var.live_test
  versioning { enabled = true }
  # A deleted file stays as a noncurrent version. Without this rule, erased data would stay with no end date.
  lifecycle_rule {
    condition { days_since_noncurrent_time = 7 }
    action { type = "Delete" }
  }
  labels = {
    app         = "govingest"
    environment = var.environment
    "test-run"  = var.test_run
  }
  # Soft delete on work, warehouse and backup is configurable. landing and evidence keep the Google default.
  soft_delete_policy {
    retention_duration_seconds = var.temporary_bucket_soft_delete_seconds
  }
}

# A live test builds its images from the commit under test. The registry exists only during the test.
resource "google_artifact_registry_repository" "test" {
  count         = var.live_test ? 1 : 0
  repository_id = var.name
  location      = var.region
  format        = "DOCKER"
}

resource "google_service_account" "sa" {
  for_each   = local.ksa
  account_id = "${var.name}-${each.key}"
}

resource "google_service_account_iam_member" "wi" {
  for_each           = { for p in flatten([for k, v in local.ksa : [for s in v : { k = k, s = s }]]) : "${p.k}-${p.s}" => p }
  service_account_id = google_service_account.sa[each.value.k].name
  role               = "roles/iam.workloadIdentityUser"
  member             = "${local.wi_member}[${local.ns}/${each.value.s}]"
  depends_on         = [google_container_cluster.this] # the cluster creates the identity pool
}

# govingest pods: create (not delete) in landing and evidence, full use of work. Lakekeeper: the warehouse.
resource "google_storage_bucket_iam_member" "runner_create" {
  for_each = google_storage_bucket.locked
  bucket   = each.value.name
  role     = "roles/storage.objectCreator"
  member   = "serviceAccount:${google_service_account.sa["runner"].email}"
}
resource "google_storage_bucket_iam_member" "runner_read" {
  for_each = google_storage_bucket.locked
  bucket   = each.value.name
  role     = "roles/storage.objectViewer"
  member   = "serviceAccount:${google_service_account.sa["runner"].email}"
}
resource "google_storage_bucket_iam_member" "runner_work" {
  bucket = google_storage_bucket.open["work"].name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.sa["runner"].email}"
}
resource "google_storage_bucket_iam_member" "lakekeeper_warehouse" {
  bucket = google_storage_bucket.open["warehouse"].name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.sa["lakekeeper"].email}"
}

# Each run reads the location of each bucket again (D31). This role gives metadata only, no data.
resource "google_storage_bucket_iam_member" "runner_location" {
  for_each = merge(google_storage_bucket.locked, google_storage_bucket.open)
  bucket   = each.value.name
  role     = "roles/storage.bucketViewer"
  member   = "serviceAccount:${google_service_account.sa["runner"].email}"
}
# The platform database writes its backups and its log archive. The tool also reads the bucket metadata.
resource "google_storage_bucket_iam_member" "backup" {
  for_each = toset(["roles/storage.objectUser", "roles/storage.bucketViewer"])
  bucket   = google_storage_bucket.open["backup"].name
  role     = each.value
  member   = "serviceAccount:${google_service_account.sa["backup"].email}"
}

resource "google_secret_manager_secret" "ref" {
  for_each  = toset(local.secret_refs)
  secret_id = "govingest-${replace(each.value, "/", "-")}"
  replication {
    user_managed {
      replicas { location = var.region }
    }
  }
}
resource "google_secret_manager_secret_iam_member" "reader" {
  for_each  = google_secret_manager_secret.ref
  secret_id = each.value.id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.sa["secrets"].email}"
}

output "env_file" {
  value = "${join("\n", [
    "CLOUD_REGION=${var.region}",
    "GCP_PROJECT=${var.project}",
    "CLUSTER_NAME=${google_container_cluster.this.name}",
    "LANDING_BUCKET=${google_storage_bucket.locked["landing"].name}",
    "EVIDENCE_BUCKET=${google_storage_bucket.locked["evidence"].name}",
    "WORK_BUCKET=${google_storage_bucket.open["work"].name}",
    "WAREHOUSE_BUCKET=${google_storage_bucket.open["warehouse"].name}",
    "BACKUP_BUCKET=${google_storage_bucket.open["backup"].name}",
    "BACKUP_IDENTITY=${google_service_account.sa["backup"].email}",
    "GOVINGEST_IDENTITY=${google_service_account.sa["runner"].email}",
    "LAKEKEEPER_IDENTITY=${google_service_account.sa["lakekeeper"].email}",
    "SECRETS_READER_IDENTITY=${google_service_account.sa["secrets"].email}",
  ])}\n"
}
output "github_variables" {
  value = { GOVINGEST_DEPLOY_GCP = "true" }
}
