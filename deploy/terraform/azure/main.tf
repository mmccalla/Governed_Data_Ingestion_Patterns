# Azure: AKS with workload identity, ADLS Gen2 with immutability on landing and evidence, Key Vault,
# GitHub OIDC deploy identity. terraform apply, then: terraform output -raw env_file > ../../env/azure.env
terraform {
  required_version = ">= 1.9"
  required_providers {
    azurerm = { source = "hashicorp/azurerm", version = "~> 4.0" }
  }
}

variable "admin_cidrs" {
  type        = list(string)
  description = "Networks that may reach the cluster API and the storage and secret endpoints (operators and the CI runner)."
}
variable "subscription_id" {
  type = string
}
variable "location" {
  type    = string
  default = "uksouth"
}
variable "name" {
  type    = string
  default = "govingest"
}
variable "github_repository" {
  type    = string
  default = "mmccalla/Governed_Data_Ingestion_Patterns"
}
variable "landing_retention_days" {
  type    = number
  default = 30
}
variable "evidence_retention_days" {
  type    = number
  default = 2555
}

provider "azurerm" {
  features {}
  subscription_id = var.subscription_id
}

data "azurerm_client_config" "me" {}

locals {
  # Written by govingest assemble from the pipeline specifications, so the list cannot drift from the code.
  secret_refs = jsondecode(file("${path.module}/../../../build/secret-refs.json")).secret_refs
  ns          = "govingest"
  locked      = { landing = var.landing_retention_days, evidence = var.evidence_retention_days }
  ksa         = { runner = ["govingest-runner", "govingest-receiver"], lakekeeper = ["lakekeeper"], secrets = ["govingest-secrets-reader"] }
}

resource "azurerm_resource_group" "this" {
  name     = var.name
  location = var.location
}

resource "azurerm_virtual_network" "this" {
  name                = var.name
  location            = azurerm_resource_group.this.location
  resource_group_name = azurerm_resource_group.this.name
  address_space       = ["10.50.0.0/16"]
}
resource "azurerm_subnet" "aks" {
  name                 = "aks"
  resource_group_name  = azurerm_resource_group.this.name
  virtual_network_name = azurerm_virtual_network.this.name
  address_prefixes     = ["10.50.0.0/20"]
  service_endpoints    = ["Microsoft.Storage", "Microsoft.KeyVault"]
}

resource "azurerm_kubernetes_cluster" "this" {
  name                      = var.name
  location                  = azurerm_resource_group.this.location
  resource_group_name       = azurerm_resource_group.this.name
  dns_prefix                = var.name
  oidc_issuer_enabled       = true
  workload_identity_enabled = true
  local_account_disabled    = true
  azure_active_directory_role_based_access_control {
    azure_rbac_enabled = true
    tenant_id          = data.azurerm_client_config.me.tenant_id
  }
  default_node_pool {
    name           = "default"
    vm_size        = "Standard_D4s_v5"
    node_count     = 3
    vnet_subnet_id = azurerm_subnet.aks.id
  }
  network_profile {
    network_plugin = "azure"
    network_policy = "azure"
  }
  api_server_access_profile {
    authorized_ip_ranges = var.admin_cidrs
  }
  identity {
    type = "SystemAssigned"
  }
}

resource "azurerm_storage_account" "this" {
  name                            = replace("${var.name}${substr(data.azurerm_client_config.me.subscription_id, 0, 8)}", "-", "")
  resource_group_name             = azurerm_resource_group.this.name
  location                        = azurerm_resource_group.this.location
  account_tier                    = "Standard"
  account_replication_type        = "ZRS"
  is_hns_enabled                  = true  # ADLS Gen2
  shared_access_key_enabled       = false # Entra ID only
  allow_nested_items_to_be_public = false
  min_tls_version                 = "TLS1_2"
  network_rules {
    default_action             = "Deny"
    bypass                     = ["AzureServices"]
    ip_rules                   = var.admin_cidrs
    virtual_network_subnet_ids = [azurerm_subnet.aks.id]
  }
}

resource "azurerm_storage_container" "c" {
  for_each           = toset(["landing", "evidence", "work", "warehouse"])
  name               = each.key
  storage_account_id = azurerm_storage_account.this.id
}
resource "azurerm_storage_container_immutability_policy" "locked" {
  for_each                              = local.locked
  storage_container_resource_manager_id = azurerm_storage_container.c[each.key].id
  immutability_period_in_days           = each.value
  protected_append_writes_all_enabled   = false
}

resource "azurerm_user_assigned_identity" "sa" {
  for_each            = local.ksa
  name                = "${var.name}-${each.key}"
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
}
resource "azurerm_federated_identity_credential" "sa" {
  for_each            = { for p in flatten([for k, v in local.ksa : [for s in v : { k = k, s = s }]]) : "${p.k}-${p.s}" => p }
  name                = each.key
  resource_group_name = azurerm_resource_group.this.name
  parent_id           = azurerm_user_assigned_identity.sa[each.value.k].id
  audience            = ["api://AzureADTokenExchange"]
  issuer              = azurerm_kubernetes_cluster.this.oidc_issuer_url
  subject             = "system:serviceaccount:${local.ns}:${each.value.s}"
}
resource "azurerm_role_assignment" "runner" {
  for_each             = toset(["landing", "evidence", "work"])
  scope                = "${azurerm_storage_account.this.id}/blobServices/default/containers/${each.key}"
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.sa["runner"].principal_id
}
resource "azurerm_role_assignment" "lakekeeper" {
  scope                = azurerm_storage_account.this.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.sa["lakekeeper"].principal_id
}
resource "azurerm_role_assignment" "lakekeeper_delegator" { # user delegation SAS for vended credentials
  scope                = azurerm_storage_account.this.id
  role_definition_name = "Storage Blob Delegator"
  principal_id         = azurerm_user_assigned_identity.sa["lakekeeper"].principal_id
}

resource "azurerm_key_vault" "this" {
  name                       = "${var.name}-${substr(data.azurerm_client_config.me.subscription_id, 0, 8)}"
  location                   = azurerm_resource_group.this.location
  resource_group_name        = azurerm_resource_group.this.name
  tenant_id                  = data.azurerm_client_config.me.tenant_id
  sku_name                   = "standard"
  rbac_authorization_enabled = true
  purge_protection_enabled   = true
  soft_delete_retention_days = 30
  network_acls {
    default_action             = "Deny"
    bypass                     = "AzureServices"
    ip_rules                   = var.admin_cidrs
    virtual_network_subnet_ids = [azurerm_subnet.aks.id]
  }
}
resource "azurerm_role_assignment" "secrets_reader" {
  scope                = azurerm_key_vault.this.id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_user_assigned_identity.sa["secrets"].principal_id
}
# Key Vault holds the values. Names: govingest-prod-crm-api-client and so on. Values are set out of band.

# GitHub Actions deploys through OIDC: no client secret.
resource "azurerm_user_assigned_identity" "deploy" {
  name                = "${var.name}-github-deploy"
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
}
resource "azurerm_federated_identity_credential" "github" {
  name                = "github-main"
  resource_group_name = azurerm_resource_group.this.name
  parent_id           = azurerm_user_assigned_identity.deploy.id
  audience            = ["api://AzureADTokenExchange"]
  issuer              = "https://token.actions.githubusercontent.com"
  subject             = "repo:${var.github_repository}:environment:azure"
}
resource "azurerm_role_assignment" "deploy" {
  scope                = azurerm_kubernetes_cluster.this.id
  role_definition_name = "Azure Kubernetes Service RBAC Cluster Admin"
  principal_id         = azurerm_user_assigned_identity.deploy.principal_id
}
resource "azurerm_role_assignment" "deploy_user" {
  scope                = azurerm_kubernetes_cluster.this.id
  role_definition_name = "Azure Kubernetes Service Cluster User Role"
  principal_id         = azurerm_user_assigned_identity.deploy.principal_id
}

output "env_file" {
  value = join("\n", [
    "CLOUD_REGION=${var.location}",
    "CLUSTER_NAME=${azurerm_kubernetes_cluster.this.name}",
    "STORAGE_ACCOUNT=${azurerm_storage_account.this.name}",
    "LANDING_BUCKET=landing",
    "EVIDENCE_BUCKET=evidence",
    "WORK_BUCKET=work",
    "WAREHOUSE_BUCKET=warehouse",
    "KEY_VAULT_URL=${azurerm_key_vault.this.vault_uri}",
    "GOVINGEST_IDENTITY=${azurerm_user_assigned_identity.sa["runner"].client_id}",
    "LAKEKEEPER_IDENTITY=${azurerm_user_assigned_identity.sa["lakekeeper"].client_id}",
    "SECRETS_READER_IDENTITY=${azurerm_user_assigned_identity.sa["secrets"].client_id}",
  ])
}
output "github_variables" {
  value = {
    AZURE_CLIENT_ID       = azurerm_user_assigned_identity.deploy.client_id
    AZURE_TENANT_ID       = data.azurerm_client_config.me.tenant_id
    AZURE_SUBSCRIPTION_ID = var.subscription_id
    AZURE_CLUSTER         = azurerm_kubernetes_cluster.this.name
    AZURE_RESOURCE_GROUP  = azurerm_resource_group.this.name
  }
}
